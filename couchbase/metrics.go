package couchbase

import (
	"context"
	"errors"
	"math"
	"os"
	"sort"
	"sync/atomic"
	"time"

	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

const (
	overflowCollectionLabel = "__other__"
	maxTrackedActionLabels  = 1000
	latencyHistogramBuckets = 14
)

type flushReason uint8

const (
	flushReasonSize flushReason = iota
	flushReasonBytes
	flushReasonBatchEnd
	flushReasonTicker
	flushReasonShutdown
)

const (
	errReasonTimeout    = "timeout"
	errReasonTempFail   = "temp_fail"
	errReasonCas        = "cas_mismatch"
	errReasonDocTooBig  = "doc_too_big"
	errReasonSubdoc     = "subdoc"
	errReasonAuth       = "auth"
	errReasonCanceled   = "canceled"
	errReasonOther      = "other"
	ignoreKeyNotFound   = "key_not_found"
	ignorePathNotFound  = "subdoc_path_not_found"
	ignoreBadMulti      = "subdoc_bad_multi"
	ignoreMultiDeleted  = "subdoc_multi_deleted"
	actionResultSuccess = "success"
	actionResultError   = "error"
)

var (
	latencyBucketBoundsSec = [latencyHistogramBuckets]float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
	}
	latencyBucketBoundsNs = [latencyHistogramBuckets]int64{
		int64(1 * time.Millisecond),
		int64(5 * time.Millisecond),
		int64(10 * time.Millisecond),
		int64(25 * time.Millisecond),
		int64(50 * time.Millisecond),
		int64(100 * time.Millisecond),
		int64(250 * time.Millisecond),
		int64(500 * time.Millisecond),
		int64(1 * time.Second),
		int64(2500 * time.Millisecond),
		int64(5 * time.Second),
		int64(10 * time.Second),
		int64(30 * time.Second),
		int64(60 * time.Second),
	}
)

// Metric holds the legacy v1.4.0 millisecond and size gauges for backward compatibility.
type Metric struct {
	ProcessLatencyMs            int64
	BulkRequestProcessLatencyMs int64
	BulkRequestSize             int64
	BulkRequestByteSize         int64
}

// HistogramSnapshot is an immutable cumulative histogram view for Prometheus scraping.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Count   uint64
	Sum     float64
}

type actionMetricKey struct {
	result     string
	actionType string
	collection string
}

// ActionMetricCount is a single snapshot entry for cbgo_couchbase_connector_action_total.
type ActionMetricCount struct {
	Result     string
	ActionType string
	Collection string
	Count      int64
}

// MetricSnapshot is a thread-safe snapshot of all Couchbase connector metrics.
type MetricSnapshot struct {
	ProcessLatencyHistogram      HistogramSnapshot
	MapperDurationHistogram      HistogramSnapshot
	BulkRequestDurationHistogram HistogramSnapshot
	Actions                      []ActionMetricCount
	ProcessLatencyMs             int64
	MapperLatencyMs              int64
	BulkRequestProcessLatencyMs  int64
	BulkRequestSize              int64
	BulkRequestByteSize          int64
	BatchInFlight                int64
	OpsInFlight                  int64
	PipelinePendingAcks          int64
	LastFlushTimestampSec        float64
	BulkRequestSuccessTotal      uint64
	BulkRequestErrorTotal        uint64
	BatchFlushSizeTotal          uint64
	BatchFlushBytesTotal         uint64
	BatchFlushBatchEndTotal      uint64
	BatchFlushTickerTotal        uint64
	BatchFlushShutdownTotal      uint64
	ErrorTimeoutTotal            uint64
	ErrorTempFailTotal           uint64
	ErrorCasMismatchTotal        uint64
	ErrorDocTooBigTotal          uint64
	ErrorSubdocTotal             uint64
	ErrorAuthTotal               uint64
	ErrorCanceledTotal           uint64
	ErrorOtherTotal              uint64
	IgnoredKeyNotFoundTotal      uint64
	IgnoredPathNotFoundTotal     uint64
	IgnoredBadMultiTotal         uint64
	IgnoredMultiDeletedTotal     uint64
	EventSkippedTotal            uint64
	PipelineSlotWaitTotal        uint64
	PipelineKeyConflictWaitTotal uint64
	RejectionLogSuccessTotal     uint64
	RejectionLogErrorTotal       uint64
}

type latencyHistogram struct {
	buckets    [latencyHistogramBuckets + 1]atomic.Uint64
	sumSecBits atomic.Uint64
}

func atomicAddFloat64(bits *atomic.Uint64, delta float64) {
	if delta == 0 {
		return
	}
	for {
		cur := bits.Load()
		next := math.Float64bits(math.Float64frombits(cur) + delta)
		if bits.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (h *latencyHistogram) observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	ns := d.Nanoseconds()
	idx := latencyHistogramBuckets
	for i, bound := range latencyBucketBoundsNs {
		if ns <= bound {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	atomicAddFloat64(&h.sumSecBits, d.Seconds())
}

func (h *latencyHistogram) snapshot() HistogramSnapshot {
	snap := HistogramSnapshot{
		Buckets: make(map[float64]uint64, latencyHistogramBuckets),
		Sum:     math.Float64frombits(h.sumSecBits.Load()),
	}
	var cumulative uint64
	for i, bound := range latencyBucketBoundsSec {
		cumulative += h.buckets[i].Load()
		snap.Buckets[bound] = cumulative
	}
	cumulative += h.buckets[latencyHistogramBuckets].Load()
	snap.Count = cumulative
	return snap
}

// classifyIgnoredKVStatus preserves legacy panicOrGo benign status semantics.
func classifyIgnoredKVStatus(err error) (string, bool) {
	if err == nil {
		return "", false
	}
	var kvErr *gocbcore.KeyValueError
	if !errors.As(err, &kvErr) {
		return "", false
	}
	switch kvErr.StatusCode {
	case memd.StatusKeyNotFound:
		return ignoreKeyNotFound, true
	case memd.StatusSubDocPathNotFound:
		return ignorePathNotFound, true
	case memd.StatusSubDocBadMulti:
		return ignoreBadMulti, true
	case memd.StatusSubDocMultiPathFailureDeleted:
		return ignoreMultiDeleted, true
	default:
		return "", false
	}
}

func classifyKVError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, gocbcore.ErrRequestCanceled) {
		return errReasonCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, gocbcore.ErrTimeout) {
		return errReasonTimeout
	}
	if errors.Is(err, gocbcore.ErrAuthenticationFailure) {
		return errReasonAuth
	}
	if errors.Is(err, gocbcore.ErrCasMismatch) {
		return errReasonCas
	}
	if errors.Is(err, gocbcore.ErrValueTooLarge) {
		return errReasonDocTooBig
	}
	if errors.Is(err, gocbcore.ErrTemporaryFailure) || errors.Is(err, gocbcore.ErrBusy) ||
		errors.Is(err, gocbcore.ErrOverload) || errors.Is(err, gocbcore.ErrDocumentLocked) {
		return errReasonTempFail
	}
	var kvErr *gocbcore.KeyValueError
	if errors.As(err, &kvErr) {
		return classifyKVStatusCode(kvErr.StatusCode)
	}
	return errReasonOther
}

func classifyKVStatusCode(code memd.StatusCode) string {
	switch code {
	case memd.StatusKeyExists:
		return errReasonCas
	case memd.StatusTooBig:
		return errReasonDocTooBig
	case memd.StatusTmpFail, memd.StatusBusy, memd.StatusOutOfMemory, memd.StatusLocked:
		return errReasonTempFail
	case memd.StatusAuthError, memd.StatusAccessError:
		return errReasonAuth
	default:
		if code >= 0xc0 && code <= 0xd3 {
			return errReasonSubdoc
		}
		return errReasonOther
	}
}

func (b *Processor) recordFlushReason(r flushReason) {
	switch r {
	case flushReasonSize:
		b.batchFlushSizeTotal.Add(1)
	case flushReasonBytes:
		b.batchFlushBytesTotal.Add(1)
	case flushReasonBatchEnd:
		b.batchFlushBatchEndTotal.Add(1)
	case flushReasonTicker:
		b.batchFlushTickerTotal.Add(1)
	case flushReasonShutdown:
		b.batchFlushShutdownTotal.Add(1)
	}
}

func (b *Processor) recordWriteError(reason string) {
	switch reason {
	case errReasonTimeout:
		b.errTimeoutTotal.Add(1)
	case errReasonTempFail:
		b.errTempFailTotal.Add(1)
	case errReasonCas:
		b.errCasTotal.Add(1)
	case errReasonDocTooBig:
		b.errDocTooBigTotal.Add(1)
	case errReasonSubdoc:
		b.errSubdocTotal.Add(1)
	case errReasonAuth:
		b.errAuthTotal.Add(1)
	case errReasonCanceled:
		b.errCanceledTotal.Add(1)
	default:
		b.errOtherTotal.Add(1)
	}
}

func (b *Processor) recordIgnoredStatus(reason string) {
	switch reason {
	case ignoreKeyNotFound:
		b.ignoredKeyNotFoundTotal.Add(1)
	case ignorePathNotFound:
		b.ignoredPathNotFoundTotal.Add(1)
	case ignoreBadMulti:
		b.ignoredBadMultiTotal.Add(1)
	case ignoreMultiDeleted:
		b.ignoredMultiDeletedTotal.Add(1)
	}
}

func (b *Processor) recordBatchActions(actions []CBActionDocument, okFlags []bool) {
	if len(actions) == 0 {
		return
	}
	b.metricMu.Lock()
	if b.actionCounters == nil {
		b.actionCounters = make(map[actionMetricKey]int64)
	}
	for i := range actions {
		result := actionResultSuccess
		if i < len(okFlags) && !okFlags[i] {
			result = actionResultError
		}
		coll := actions[i].CollectionName
		if coll == "" {
			coll = b.defaultCollection
		}
		scope := actions[i].ScopeName
		if scope == "" {
			scope = b.defaultScope
		}
		label := coll
		if scope != "" && scope != "_default" {
			label = scope + "." + coll
		}
		key := actionMetricKey{
			result:     result,
			actionType: string(actions[i].Type),
			collection: label,
		}
		if _, exists := b.actionCounters[key]; !exists && len(b.actionCounters) >= maxTrackedActionLabels {
			key.collection = overflowCollectionLabel
		}
		b.actionCounters[key]++
	}
	b.metricMu.Unlock()
}

func (b *Processor) recordBatchCompletion(duration time.Duration, eventTime time.Time, actionCount int, byteSize int64, failed bool) {
	dur := max(duration, 0)
	b.bulkDurationHist.observe(dur)
	if failed {
		b.bulkRequestErrorTotal.Add(1)
	} else {
		b.bulkRequestSuccessTotal.Add(1)
		b.lastFlushTimeUnixNano.Store(time.Now().UnixNano())
	}
	var e2eMs int64
	hasE2E := !eventTime.IsZero()
	if hasE2E {
		e2e := max(time.Since(eventTime), 0)
		b.processLatencyHist.observe(e2e)
		e2eMs = e2e.Milliseconds()
	}
	b.metricMu.Lock()
	if b.metric == nil {
		b.metric = &Metric{}
	}
	if hasE2E {
		b.metric.ProcessLatencyMs = e2eMs
	}
	b.metric.BulkRequestProcessLatencyMs = dur.Milliseconds()
	b.metric.BulkRequestSize = int64(actionCount)
	b.metric.BulkRequestByteSize = byteSize
	b.metricMu.Unlock()
}

// RecordMapperDuration observes micro-batch mapping execution time and updates the legacy ms gauge.
func (b *Processor) RecordMapperDuration(d time.Duration) {
	if b == nil {
		return
	}
	dur := max(d, 0)
	b.mapperDurationHist.observe(dur)
	b.mapperLatencyMs.Store(dur.Milliseconds())
}

// RecordSkippedEvents increments the counter for DCP events discarded by the mapper.
func (b *Processor) RecordSkippedEvents(skipped uint64) {
	if b == nil || skipped == 0 {
		return
	}
	b.eventSkippedTotal.Add(skipped)
}

// GetMapperLatencyMs returns the latest mapper execution time in milliseconds.
func (b *Processor) GetMapperLatencyMs() int64 {
	if b == nil {
		return 0
	}
	return b.mapperLatencyMs.Load()
}

// GetMetric returns a thread-safe copy of the legacy Metric gauges.
func (b *Processor) GetMetric() *Metric {
	if b == nil {
		return &Metric{}
	}
	b.metricMu.Lock()
	defer b.metricMu.Unlock()
	if b.metric == nil {
		return &Metric{}
	}
	cp := *b.metric
	return &cp
}

// SnapshotMetrics copies all connector metrics safely without holding locks during Prometheus emission.
func (b *Processor) SnapshotMetrics() MetricSnapshot {
	var snap MetricSnapshot
	if b == nil {
		return snap
	}

	b.metricMu.Lock()
	if b.metric != nil {
		snap.ProcessLatencyMs = b.metric.ProcessLatencyMs
		snap.BulkRequestProcessLatencyMs = b.metric.BulkRequestProcessLatencyMs
		snap.BulkRequestSize = b.metric.BulkRequestSize
		snap.BulkRequestByteSize = b.metric.BulkRequestByteSize
	}
	var actions []ActionMetricCount
	if len(b.actionCounters) > 0 {
		actions = make([]ActionMetricCount, 0, len(b.actionCounters))
		for k, cnt := range b.actionCounters {
			actions = append(actions, ActionMetricCount{
				Result:     k.result,
				ActionType: k.actionType,
				Collection: k.collection,
				Count:      cnt,
			})
		}
	}
	b.metricMu.Unlock()

	if len(actions) > 1 {
		sort.Slice(actions, func(i, j int) bool {
			if actions[i].Result != actions[j].Result {
				return actions[i].Result < actions[j].Result
			}
			if actions[i].ActionType != actions[j].ActionType {
				return actions[i].ActionType < actions[j].ActionType
			}
			return actions[i].Collection < actions[j].Collection
		})
	}
	snap.Actions = actions
	snap.MapperLatencyMs = b.mapperLatencyMs.Load()
	b.snapshotAtomicCounters(&snap)
	if b.pipeline != nil {
		snap.PipelinePendingAcks = int64(b.pipeline.pendingCount())
		snap.PipelineSlotWaitTotal = b.pipeline.slotWaitTotal.Load()
		snap.PipelineKeyConflictWaitTotal = b.pipeline.keyConflictWaitTotal.Load()
	}
	if rp, ok := b.sinkResponseHandler.(rejectionMetricsProvider); ok {
		snap.RejectionLogSuccessTotal, snap.RejectionLogErrorTotal = rp.SnapshotRejectionMetrics()
	}
	snap.ProcessLatencyHistogram = b.processLatencyHist.snapshot()
	snap.MapperDurationHistogram = b.mapperDurationHist.snapshot()
	snap.BulkRequestDurationHistogram = b.bulkDurationHist.snapshot()
	return snap
}

func (b *Processor) snapshotAtomicCounters(snap *MetricSnapshot) {
	snap.BatchInFlight = b.batchInFlight.Load()
	snap.OpsInFlight = b.opsInFlight.Load()
	snap.BulkRequestSuccessTotal = b.bulkRequestSuccessTotal.Load()
	snap.BulkRequestErrorTotal = b.bulkRequestErrorTotal.Load()
	snap.BatchFlushSizeTotal = b.batchFlushSizeTotal.Load()
	snap.BatchFlushBytesTotal = b.batchFlushBytesTotal.Load()
	snap.BatchFlushBatchEndTotal = b.batchFlushBatchEndTotal.Load()
	snap.BatchFlushTickerTotal = b.batchFlushTickerTotal.Load()
	snap.BatchFlushShutdownTotal = b.batchFlushShutdownTotal.Load()
	snap.ErrorTimeoutTotal = b.errTimeoutTotal.Load()
	snap.ErrorTempFailTotal = b.errTempFailTotal.Load()
	snap.ErrorCasMismatchTotal = b.errCasTotal.Load()
	snap.ErrorDocTooBigTotal = b.errDocTooBigTotal.Load()
	snap.ErrorSubdocTotal = b.errSubdocTotal.Load()
	snap.ErrorAuthTotal = b.errAuthTotal.Load()
	snap.ErrorCanceledTotal = b.errCanceledTotal.Load()
	snap.ErrorOtherTotal = b.errOtherTotal.Load()
	snap.IgnoredKeyNotFoundTotal = b.ignoredKeyNotFoundTotal.Load()
	snap.IgnoredPathNotFoundTotal = b.ignoredPathNotFoundTotal.Load()
	snap.IgnoredBadMultiTotal = b.ignoredBadMultiTotal.Load()
	snap.IgnoredMultiDeletedTotal = b.ignoredMultiDeletedTotal.Load()
	snap.EventSkippedTotal = b.eventSkippedTotal.Load()
	if lastNs := b.lastFlushTimeUnixNano.Load(); lastNs > 0 {
		snap.LastFlushTimestampSec = float64(lastNs) / float64(time.Second)
	}
}
