package couchbase

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
)

const defaultShutdownDrainTimeout = 15 * time.Second

// Processor batches, orders, and pipelines target Couchbase KV operations with
// strict per-(scope, collection, key) ordering and FIFO DCP offset acknowledgment.
type Processor struct {
	sinkResponseHandler      SinkResponseHandler
	targetClient             TargetClient
	client                   Client
	metric                   *Metric
	pipeline                 *processorPipeline
	dcpCheckpointCommit      func()
	inflightCh               chan struct{}
	batchTicker              *time.Ticker
	stopCh                   chan struct{}
	reqCtx                   context.Context
	reqCancel                context.CancelFunc
	actionCounters           map[actionMetricKey]int64
	batch                    []CBActionDocument
	pendingAcks              []func()
	latestEventTime          time.Time
	defaultScope             string
	defaultCollection        string
	processLatencyHist       latencyHistogram
	mapperDurationHist       latencyHistogram
	bulkDurationHist         latencyHistogram
	requestTimeout           time.Duration
	batchTickerDuration      time.Duration
	shutdownDrainTimeout     time.Duration
	batchByteSizeLimit       int64
	batchByteSize            int64
	batchSizeLimit           int
	concurrentRequest        int
	mapperLatencyMs          atomic.Int64
	batchInFlight            atomic.Int64
	opsInFlight              atomic.Int64
	lastFlushTimeUnixNano    atomic.Int64
	bulkRequestSuccessTotal  atomic.Uint64
	bulkRequestErrorTotal    atomic.Uint64
	batchFlushSizeTotal      atomic.Uint64
	batchFlushBytesTotal     atomic.Uint64
	batchFlushBatchEndTotal  atomic.Uint64
	batchFlushTickerTotal    atomic.Uint64
	batchFlushShutdownTotal  atomic.Uint64
	errTimeoutTotal          atomic.Uint64
	errTempFailTotal         atomic.Uint64
	errCasTotal              atomic.Uint64
	errDocTooBigTotal        atomic.Uint64
	errSubdocTotal           atomic.Uint64
	errAuthTotal             atomic.Uint64
	errCanceledTotal         atomic.Uint64
	errOtherTotal            atomic.Uint64
	ignoredKeyNotFoundTotal  atomic.Uint64
	ignoredPathNotFoundTotal atomic.Uint64
	ignoredBadMultiTotal     atomic.Uint64
	ignoredMultiDeletedTotal atomic.Uint64
	eventSkippedTotal        atomic.Uint64
	flushLock                sync.Mutex
	commitMu                 sync.Mutex
	loopMu                   sync.Mutex
	loopsWG                  sync.WaitGroup
	metricMu                 sync.Mutex
	syncFatalMu              sync.Mutex
	syncFatal                any
	closeOnce                sync.Once
	stopChClosed             bool
	hasUncommittedAcks       atomic.Bool
	batchLoopRunning         atomic.Bool
	forceCommit              atomic.Bool
	stopping                 atomic.Bool
	shuttingDown             atomic.Bool
	explicitClose            atomic.Bool
	syncCanceled             atomic.Bool
	closing                  atomic.Bool
	finiteMode               bool
	manualCommit             bool
	isDcpRebalancing         bool
}

// NewProcessor initializes a Processor preserving the original constructor signature.
// If sinkResponseHandler implements SinkResponseHandlerInitializer, OnInit is invoked once.
func NewProcessor(
	cfg *config.Config,
	c Client,
	dcpCheckpointCommit func(),
	sinkResponseHandler SinkResponseHandler,
	targetClient TargetClient,
) (*Processor, error) {
	if cfg == nil {
		return nil, errors.New("couchbase processor: config cannot be nil")
	}
	if c == nil {
		return nil, errors.New("couchbase processor: client cannot be nil")
	}
	cloned := cfg.Clone()
	cloned.ApplyDefaults()
	if err := cloned.Couchbase.ValidateRuntime(); err != nil {
		return nil, err
	}
	byteLimit, err := config.ParseBatchByteSizeLimit(cloned.Couchbase.BatchByteSizeLimit)
	if err != nil {
		return nil, err
	}

	reqCtx, reqCancel := context.WithCancel(context.Background())
	if initHandler, ok := sinkResponseHandler.(SinkResponseHandlerInitializer); ok {
		if err := initHandler.OnInit(&SinkResponseHandlerInitContext{
			Context:      reqCtx,
			Client:       c,
			TargetClient: targetClient,
			Config:       cloned.Couchbase.Clone(),
		}); err != nil {
			reqCancel()
			return nil, err
		}
	}
	conc := max(cloned.Couchbase.ConcurrentRequest, 1)
	maxInflight := max(cloned.Couchbase.MaxInflightRequests, 1)
	p := &Processor{
		client:               c,
		requestTimeout:       cloned.Couchbase.RequestTimeout,
		dcpCheckpointCommit:  dcpCheckpointCommit,
		metric:               &Metric{},
		sinkResponseHandler:  sinkResponseHandler,
		targetClient:         targetClient,
		inflightCh:           make(chan struct{}, maxInflight),
		stopCh:               make(chan struct{}),
		reqCtx:               reqCtx,
		reqCancel:            reqCancel,
		actionCounters:       make(map[actionMetricKey]int64),
		batch:                make([]CBActionDocument, 0, min(max(cloned.Couchbase.BatchSizeLimit, 16), 2048)),
		defaultScope:         cloned.Couchbase.ScopeName,
		defaultCollection:    cloned.Couchbase.CollectionName,
		batchSizeLimit:       cloned.Couchbase.BatchSizeLimit,
		batchByteSizeLimit:   byteLimit,
		batchTickerDuration:  cloned.Couchbase.BatchTickerDuration,
		concurrentRequest:    conc,
		shutdownDrainTimeout: defaultShutdownDrainTimeout,
		finiteMode:           cloned.Dcp.Dcp.Mode == "finite",
		manualCommit:         strings.EqualFold(strings.TrimSpace(cloned.Dcp.Checkpoint.Type), "manual"),
	}
	if conc > 1 {
		p.pipeline = newProcessorPipeline(conc, p.batchSizeLimit)
	}
	return p, nil
}

func (b *Processor) isClosed() bool {
	return b == nil || b.closing.Load()
}

// IsClosed reports whether Close has been initiated on the processor.
func (b *Processor) IsClosed() bool {
	return b.isClosed()
}

// IsShuttingDown reports whether shutdown has begun.
func (b *Processor) IsShuttingDown() bool {
	return b != nil && b.shuttingDown.Load()
}

// IsStopping reports whether the DCP stream is stopping.
func (b *Processor) IsStopping() bool {
	return b != nil && b.stopping.Load()
}

// SetStopping toggles the stream-stopping flag used by DcpEventHandler.
func (b *Processor) SetStopping(v bool) {
	if b != nil {
		b.stopping.Store(v)
	}
}

// MarkShuttingDown marks the processor as entering graceful shutdown.
func (b *Processor) MarkShuttingDown() {
	if b != nil {
		b.shuttingDown.Store(true)
	}
}

// MarkExplicitClose distinguishes explicit Close() calls from finite-mode natural completion.
func (b *Processor) MarkExplicitClose() {
	if b != nil {
		b.explicitClose.Store(true)
	}
}

// SetForceCommit toggles synchronous pipeline draining during rebalance and shutdown.
func (b *Processor) SetForceCommit(v bool) {
	if b != nil {
		b.forceCommit.Store(v)
	}
}

func (b *Processor) isForceCommit() bool {
	return b != nil && b.forceCommit.Load()
}

// Cancel cancels in-flight target Couchbase requests (e.g. when bounded shutdown expires).
func (b *Processor) Cancel() {
	if b == nil {
		return
	}
	b.syncCanceled.Store(true)
	if b.reqCancel != nil {
		b.reqCancel()
	}
	if b.pipeline != nil {
		b.pipeline.wake()
	}
}

func (b *Processor) latchSyncFatal(v any) {
	b.syncFatalMu.Lock()
	if b.syncFatal == nil {
		b.syncFatal = v
	}
	b.syncFatalMu.Unlock()
}

func (b *Processor) peekSyncFatal() any {
	b.syncFatalMu.Lock()
	v := b.syncFatal
	b.syncFatalMu.Unlock()
	return v
}

func (b *Processor) takeSyncFatal() any {
	b.syncFatalMu.Lock()
	v := b.syncFatal
	b.syncFatal = nil
	b.syncFatalMu.Unlock()
	return v
}

func (b *Processor) hasFatalErr() bool {
	if b.peekSyncFatal() != nil {
		return true
	}
	return b.pipeline != nil && b.pipeline.peekFatalErr() != nil
}

func (b *Processor) wasCanceled() bool {
	if b.syncCanceled.Load() {
		return true
	}
	return b.pipeline != nil && b.pipeline.isCanceled()
}

// TakeFatalErr consumes and returns any latched fatal error from sync or pipelined flushes.
func (b *Processor) TakeFatalErr() any {
	if b == nil {
		return nil
	}
	if sf := b.takeSyncFatal(); sf != nil {
		return sf
	}
	if b.pipeline != nil {
		return b.pipeline.takeFatalErr()
	}
	return nil
}

func (b *Processor) closeStopChLocked() {
	if !b.stopChClosed && b.stopCh != nil {
		close(b.stopCh)
		b.stopChClosed = true
	}
}

// StartProcessor starts the background flush ticker for callers using the legacy AddActions API.
func (b *Processor) StartProcessor() {
	if b == nil || b.batchTickerDuration <= 0 {
		return
	}
	b.loopMu.Lock()
	if b.isClosed() || b.batchLoopRunning.Load() {
		b.loopMu.Unlock()
		return
	}
	ticker := time.NewTicker(b.batchTickerDuration)
	b.batchTicker = ticker
	b.batchLoopRunning.Store(true)
	b.loopsWG.Add(1)
	stopCh := b.stopCh
	b.loopMu.Unlock()

	go func() {
		defer func() {
			ticker.Stop()
			b.batchLoopRunning.Store(false)
			b.loopsWG.Done()
		}()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				b.flushMessagesWithReason(flushReasonTicker)
			}
		}
	}()
}

func (b *Processor) commitAfterAck(commitFn func()) {
	if !b.manualCommit {
		return
	}
	b.hasUncommittedAcks.Store(true)
	b.runCommit(commitFn)
}

// FlushPendingCommit commits acknowledged checkpoints in manual checkpoint mode.
func (b *Processor) FlushPendingCommit() {
	if b == nil || !b.manualCommit || b.hasFatalErr() || b.wasCanceled() {
		return
	}
	if !b.hasUncommittedAcks.Load() {
		return
	}
	b.runCommit(b.dcpCheckpointCommit)
}

func (b *Processor) runCommit(commitFn func()) {
	if !b.manualCommit {
		return
	}
	fn := commitFn
	if fn == nil {
		fn = b.dcpCheckpointCommit
	}
	if fn == nil {
		return
	}
	b.commitMu.Lock()
	defer b.commitMu.Unlock()
	if b.hasFatalErr() || b.wasCanceled() {
		return
	}
	if !b.hasUncommittedAcks.Swap(false) {
		return
	}
	fn()
}

// Drain waits for all in-flight pipelined batches and re-panics any latched fatal error.
func (b *Processor) Drain() {
	if b == nil {
		return
	}
	if b.pipeline != nil {
		b.pipeline.drain(true)
	}
	if sf := b.takeSyncFatal(); sf != nil {
		panic(sf)
	}
}

// DrainErr waits for in-flight batches without panicking, keeping any fatal error latched.
func (b *Processor) DrainErr() any {
	if b == nil {
		return nil
	}
	var pf any
	if b.pipeline != nil {
		pf = b.pipeline.drain(false)
	}
	if sf := b.peekSyncFatal(); sf != nil {
		return sf
	}
	return pf
}

// Close flushes buffered legacy actions, drains in-flight requests within a bounded timeout,
// commits pending manual checkpoints, stops background loops, and closes handler & client.
func (b *Processor) Close() {
	if b == nil {
		return
	}
	b.closeOnce.Do(func() {
		b.MarkShuttingDown()
		b.closing.Store(true)

		drainTimeout := b.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultShutdownDrainTimeout
		}
		timer := time.AfterFunc(drainTimeout, b.Cancel)
		defer timer.Stop()

		b.loopMu.Lock()
		b.closeStopChLocked()
		if b.batchTicker != nil {
			b.batchTicker.Stop()
		}
		b.loopMu.Unlock()
		if b.pipeline != nil {
			b.pipeline.wake()
		}

		b.flushLock.Lock()
		if len(b.batch) > 0 && !b.isDcpRebalancing && !b.syncCanceled.Load() && b.peekSyncFatal() == nil {
			b.flushBufferLocked(flushReasonShutdown)
		}
		b.flushLock.Unlock()

		if b.pipeline != nil {
			b.pipeline.drain(false)
		}
		b.loopsWG.Wait()
		b.FlushPendingCommit()

		if closer, ok := b.sinkResponseHandler.(SinkResponseHandlerCloser); ok {
			closer.Close()
		}
		if b.client != nil {
			b.client.Close()
		}
		if b.reqCancel != nil {
			b.reqCancel()
		}
	})
}

func (b *Processor) flushMessagesWithReason(reason flushReason) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isDcpRebalancing {
		return
	}
	if len(b.batch) > 0 {
		b.flushBufferLocked(reason)
	}
	b.FlushPendingCommit()
}

func (b *Processor) flushBufferLocked(reason flushReason) {
	actions := make([]CBActionDocument, len(b.batch))
	copy(actions, b.batch)
	byteSize := b.batchByteSize
	evTime := b.latestEventTime
	acks := append([]func(){}, b.pendingAcks...)

	clear(b.batch)
	b.batch = b.batch[:0]
	b.batchByteSize = 0
	b.latestEventTime = time.Time{}
	clear(b.pendingAcks)
	b.pendingAcks = b.pendingAcks[:0]

	b.loopMu.Lock()
	if b.batchTicker != nil && b.batchLoopRunning.Load() {
		b.batchTicker.Reset(b.batchTickerDuration)
	}
	b.loopMu.Unlock()

	panicVal, canceled := b.executeActionsSafe(actions, byteSize, evTime)
	b.recordFlushReason(reason)
	if panicVal != nil {
		b.latchSyncFatal(panicVal)
		if !b.IsStopping() && !b.isClosed() {
			panic(panicVal)
		}
		return
	}
	if canceled {
		b.syncCanceled.Store(true)
		return
	}
	for _, ack := range acks {
		if ack != nil {
			ack()
		}
	}
	if len(acks) > 0 {
		b.commitAfterAck(nil)
	}
}

// PrepareStartRebalancing drops un-acked legacy buffered actions while rebalancing.
func (b *Processor) PrepareStartRebalancing() {
	if b == nil {
		return
	}
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	b.isDcpRebalancing = true
	clear(b.batch)
	b.batch = b.batch[:0]
	b.batchByteSize = 0
	b.latestEventTime = time.Time{}
	clear(b.pendingAcks)
	b.pendingAcks = b.pendingAcks[:0]
}

// PrepareEndRebalancing resumes legacy action buffering after rebalance finishes.
func (b *Processor) PrepareEndRebalancing() {
	if b == nil {
		return
	}
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	b.isDcpRebalancing = false
}

// AddActions appends actions for the legacy single-event Listener API.
// Unlike v1.4.0, ctx.Ack() is deferred strictly until AFTER the target KV write succeeds.
func (b *Processor) AddActions(
	ctx *models.ListenerContext,
	eventTime time.Time,
	actions []CBActionDocument,
	isLastChunk bool,
) {
	if b == nil || b.isClosed() {
		return
	}
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.isDcpRebalancing {
		logger.Log.Warn("could not add new action to batch while rebalancing")
		return
	}
	for i := range actions {
		act := actions[i]
		act.EventTime = eventTime
		b.batchByteSize += int64(act.EffectiveSize())
		b.batch = append(b.batch, act)
	}
	if eventTime.After(b.latestEventTime) {
		b.latestEventTime = eventTime
	}
	if isLastChunk && ctx != nil && ctx.Ack != nil {
		b.pendingAcks = append(b.pendingAcks, ctx.Ack)
	}
	if len(b.batch) >= b.batchSizeLimit {
		b.flushBufferLocked(flushReasonSize)
	} else if b.batchByteSize >= b.batchByteSizeLimit {
		b.flushBufferLocked(flushReasonBytes)
	}
}

func (b *Processor) resolveOrderingKey(act *CBActionDocument) string {
	if len(act.ID) == 0 {
		return ""
	}
	scope := act.ScopeName
	if scope == "" {
		scope = b.defaultScope
	}
	coll := act.CollectionName
	if coll == "" {
		coll = b.defaultCollection
	}
	return scope + "\x00" + coll + "\x00" + string(act.ID)
}

func (b *Processor) preAppendFlushReason(curLen int, curBytes, nextBytes int64) (flushReason, bool) {
	if curLen == 0 {
		return 0, false
	}
	if curLen >= b.batchSizeLimit {
		return flushReasonSize, true
	}
	if b.batchByteSizeLimit > 0 && curBytes+nextBytes > b.batchByteSizeLimit {
		return flushReasonBytes, true
	}
	return 0, false
}

func (b *Processor) postAppendFlushReason(curLen int, curBytes int64) (flushReason, bool) {
	if curLen >= b.batchSizeLimit {
		return flushReasonSize, true
	}
	if b.batchByteSizeLimit > 0 && curBytes >= b.batchByteSizeLimit {
		return flushReasonBytes, true
	}
	return 0, false
}

// ProcessBatch maps and writes an owned go-dcp micro-batch, calling ackFn in strict FIFO order
// only after all target Couchbase writes for the batch succeed (or are handled by SinkResponseHandler).
func (b *Processor) ProcessBatch(
	count int,
	mapAt func(i int) (time.Time, []CBActionDocument),
	ackFn func(),
	commitFn func(),
) {
	if b == nil || b.isClosed() {
		return
	}
	if b.pipeline != nil {
		b.processBatchPipelined(count, mapAt, ackFn, commitFn)
		return
	}
	b.processBatchSync(count, mapAt, ackFn, commitFn)
}

func (b *Processor) checkSyncFatalOrHalted() bool {
	if sf := b.peekSyncFatal(); sf != nil {
		if !b.IsStopping() && !b.isClosed() {
			panic(b.takeSyncFatal())
		}
		return true
	}
	return b.syncCanceled.Load() || b.isClosed()
}

func (b *Processor) processBatchSync(
	count int,
	mapAt func(i int) (time.Time, []CBActionDocument),
	ackFn func(),
	commitFn func(),
) {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()
	if b.checkSyncFatalOrHalted() {
		return
	}

	chunk := make([]CBActionDocument, 0, min(max(count, 16), b.batchSizeLimit))
	var chunkBytes int64
	var latestEv time.Time

	flushChunk := func(reason flushReason) bool {
		if len(chunk) == 0 {
			return true
		}
		panicVal, canceled := b.executeActionsSafe(chunk, chunkBytes, latestEv)
		b.recordFlushReason(reason)
		clear(chunk)
		chunk = chunk[:0]
		chunkBytes = 0
		latestEv = time.Time{}
		if panicVal != nil {
			b.latchSyncFatal(panicVal)
			if !b.IsStopping() && !b.isClosed() {
				panic(panicVal)
			}
			return false
		}
		if canceled {
			b.syncCanceled.Store(true)
			return false
		}
		return true
	}

	for i := range count {
		evTime, actions := mapAt(i)
		for j := range actions {
			act := actions[j]
			if act.EventTime.IsZero() {
				act.EventTime = evTime
			}
			est := int64(act.EffectiveSize())
			if reason, full := b.preAppendFlushReason(len(chunk), chunkBytes, est); full {
				if !flushChunk(reason) {
					return
				}
			}
			chunk = append(chunk, act)
			chunkBytes += est
			if evTime.After(latestEv) {
				latestEv = evTime
			}
		}
	}

	if len(chunk) > 0 {
		reason := flushReasonBatchEnd
		if r, full := b.postAppendFlushReason(len(chunk), chunkBytes); full {
			reason = r
		}
		if !flushChunk(reason) {
			return
		}
	}

	if ackFn != nil {
		ackFn()
	}
	if ackFn != nil || commitFn != nil {
		b.commitAfterAck(commitFn)
	}
}

func (b *Processor) rotateFullSlot(slot *batchSlot, nextBytes int64) (*batchSlot, bool, bool) {
	reason, full := b.preAppendFlushReason(len(slot.actions), slot.byteSize, nextBytes)
	if !full {
		return slot, false, true
	}
	if !b.pipeline.submit(b, slot, nil, nil, false) {
		return nil, false, false
	}
	b.recordFlushReason(reason)
	next, ok := b.pipeline.acquireSlot(b, b.batchSizeLimit)
	return next, true, ok
}

func (b *Processor) finalizePipelinedSlot(
	slot *batchSlot,
	submitted int,
	ackFn func(),
	commitFn func(),
	mappingActive *bool,
) {
	if len(slot.actions) > 0 {
		reason := flushReasonBatchEnd
		if r, full := b.postAppendFlushReason(len(slot.actions), slot.byteSize); full {
			reason = r
		}
		*mappingActive = false
		if b.pipeline.submit(b, slot, ackFn, commitFn, true) {
			b.recordFlushReason(reason)
			if b.isForceCommit() {
				b.pipeline.drain(!b.IsStopping() && !b.isClosed())
			}
		}
		return
	}

	b.pipeline.recycleSlot(slot, b.batchSizeLimit)
	if submitted > 0 || ackFn != nil || commitFn != nil {
		*mappingActive = false
		if b.pipeline.submitSkipped(b, ackFn, commitFn, true) && b.isForceCommit() {
			b.pipeline.drain(!b.IsStopping() && !b.isClosed())
		}
	}
}

func (b *Processor) processBatchPipelined(
	count int,
	mapAt func(i int) (time.Time, []CBActionDocument),
	ackFn func(),
	commitFn func(),
) {
	if !b.pipeline.beginMapping(b) {
		return
	}
	mappingActive := true
	var slot *batchSlot
	defer func() {
		if slot != nil {
			b.pipeline.recycleSlot(slot, b.batchSizeLimit)
		}
		if mappingActive {
			b.pipeline.endMapping()
		}
	}()

	var ok bool
	slot, ok = b.pipeline.acquireSlot(b, b.batchSizeLimit)
	if !ok {
		return
	}

	submitted := 0
	for i := range count {
		evTime, actions := mapAt(i)
		for j := range actions {
			act := actions[j]
			if act.EventTime.IsZero() {
				act.EventTime = evTime
			}
			est := int64(act.EffectiveSize())
			cur := slot
			slot = nil
			var rotated bool
			slot, rotated, ok = b.rotateFullSlot(cur, est)
			if !ok {
				return
			}
			if rotated {
				submitted++
			}
			slot.add(act, est, b.resolveOrderingKey(&act), evTime)
		}
	}

	cur := slot
	slot = nil
	b.finalizePipelinedSlot(cur, submitted, ackFn, commitFn, &mappingActive)
}

func (b *Processor) isShutdownCancellation(err error) bool {
	if err == nil {
		return false
	}
	if b.reqCtx != nil && b.reqCtx.Err() != nil {
		if b.finiteMode && !b.explicitClose.Load() {
			return false
		}
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, gocbcore.ErrRequestCanceled) {
		return b.IsShuttingDown() || b.IsStopping() || b.isClosed()
	}
	if errors.Is(err, context.DeadlineExceeded) && b.IsShuttingDown() {
		return !b.finiteMode || b.explicitClose.Load()
	}
	return false
}

func (b *Processor) buildSameKeyChains(actions []CBActionDocument) (nextSameKey []int, isHead []bool) {
	n := len(actions)
	nextSameKey = make([]int, n)
	isHead = make([]bool, n)
	lastPos := make(map[string]int, n)
	for i := range n {
		nextSameKey[i] = -1
		isHead[i] = true
		k := b.resolveOrderingKey(&actions[i])
		if k == "" {
			continue
		}
		if prev, dup := lastPos[k]; dup {
			nextSameKey[prev] = i
			isHead[i] = false
		}
		lastPos[k] = i
	}
	return nextSameKey, isHead
}

func (b *Processor) acquireInflight(ctx context.Context) bool {
	select {
	case b.inflightCh <- struct{}{}:
		b.opsInFlight.Add(1)
		return true
	case <-ctx.Done():
		return false
	}
}

func (b *Processor) releaseInflight() {
	b.opsInFlight.Add(-1)
	<-b.inflightCh
}

func (b *Processor) dispatchOrderedActions(ctx context.Context, actions []CBActionDocument) []error {
	n := len(actions)
	errs := make([]error, n)
	nextSameKey, isHead := b.buildSameKeyChains(actions)

	var remaining atomic.Int64
	remaining.Store(int64(n))
	doneCh := make(chan struct{})
	finishOne := func() {
		if remaining.Add(-1) == 0 {
			close(doneCh)
		}
	}

	var runChain func(startIdx int, holdsToken bool)
	runChain = func(startIdx int, holdsToken bool) {
		idx := startIdx
		for idx >= 0 {
			if ctxErr := ctx.Err(); ctxErr != nil {
				if holdsToken {
					b.releaseInflight()
				}
				for cur := idx; cur >= 0; cur = nextSameKey[cur] {
					errs[cur] = ctxErr
					finishOne()
				}
				return
			}
			curIdx := idx
			// Single atomic state handoff between Execute caller and async callback:
			// 0 = pending, 1 = callback won (caller continues chain), 2 = caller returned (callback continues chain).
			var handoff atomic.Int32
			var once sync.Once
			b.client.Execute(ctx, &actions[curIdx], func(opErr error) {
				once.Do(func() {
					errs[curIdx] = opErr
					if handoff.CompareAndSwap(0, 1) {
						return
					}
					nxt := nextSameKey[curIdx]
					if nxt >= 0 {
						finishOne()
						runChain(nxt, holdsToken)
						return
					}
					if holdsToken {
						b.releaseInflight()
					}
					finishOne()
				})
			})
			if handoff.CompareAndSwap(0, 2) {
				return
			}
			// Callback completed before Execute returned; continue iteratively to avoid stack growth.
			nxt := nextSameKey[curIdx]
			if nxt >= 0 {
				finishOne()
				idx = nxt
				continue
			}
			if holdsToken {
				b.releaseInflight()
			}
			finishOne()
			return
		}
		if holdsToken {
			b.releaseInflight()
		}
	}

	for i := range n {
		if !isHead[i] {
			continue
		}
		if !b.acquireInflight(ctx) {
			runChain(i, false)
			continue
		}
		runChain(i, true)
	}

	<-doneCh
	return errs
}

func (b *Processor) makeRetryFunc(action *CBActionDocument) func(context.Context) error {
	return func(ctx context.Context) error {
		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), b.requestTimeout)
			defer cancel()
		}
		if !b.acquireInflight(ctx) {
			return ctx.Err()
		}
		errCh := make(chan error, 1)
		b.client.Execute(ctx, action, func(err error) {
			b.releaseInflight()
			errCh <- err
		})
		return <-errCh
	}
}

func (b *Processor) executeActionsSafe(actions []CBActionDocument, estBytes int64, eventTime time.Time) (panicVal any, canceled bool) {
	if len(actions) == 0 {
		return nil, false
	}
	started := time.Now()
	parent := b.reqCtx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, b.requestTimeout)
	defer cancel()

	errs := b.dispatchOrderedActions(ctx, actions)
	okFlags := make([]bool, len(actions))
	var firstErr error
	var firstCancelErr error

	for i, opErr := range errs {
		if opErr == nil {
			okFlags[i] = true
			continue
		}
		if ignReason, ignored := classifyIgnoredKVStatus(opErr); ignored {
			b.recordIgnoredStatus(ignReason)
			okFlags[i] = true
			errs[i] = nil
			continue
		}
		reason := classifyKVError(opErr)
		b.recordWriteError(reason)
		if b.isShutdownCancellation(opErr) {
			if firstCancelErr == nil {
				firstCancelErr = opErr
			}
			continue
		}
		if firstErr == nil {
			firstErr = opErr
		}
	}

	b.recordBatchActions(actions, okFlags)
	if firstCancelErr != nil && firstErr == nil {
		b.recordBatchCompletion(time.Since(started), eventTime, len(actions), estBytes, true)
		return nil, true
	}
	if firstErr != nil && b.sinkResponseHandler == nil {
		b.recordBatchCompletion(time.Since(started), eventTime, len(actions), estBytes, true)
		logger.Log.Error("error while write", "error", config.SanitizeCredentialsInText(firstErr.Error()))
		return firstErr, false
	}

	if b.sinkResponseHandler != nil {
		if hp := b.invokeSinkResponseHandler(actions, errs); hp != nil {
			b.recordBatchCompletion(time.Since(started), eventTime, len(actions), estBytes, true)
			if err, ok := hp.(error); ok && b.isShutdownCancellation(err) {
				return nil, true
			}
			return hp, false
		}
	}

	if firstCancelErr != nil {
		b.recordBatchCompletion(time.Since(started), eventTime, len(actions), estBytes, true)
		return nil, true
	}
	b.recordBatchCompletion(time.Since(started), eventTime, len(actions), estBytes, firstErr != nil)
	return nil, false
}

func (b *Processor) invokeSinkResponseHandler(actions []CBActionDocument, errs []error) (panicVal any) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	for i := range actions {
		act := &actions[i]
		s := &SinkResponseHandlerContext{
			Action:       act,
			TargetClient: b.targetClient,
			Retry:        b.makeRetryFunc(act),
			Err:          errs[i],
		}
		if errs[i] == nil {
			b.sinkResponseHandler.OnSuccess(s)
		} else {
			if b.isShutdownCancellation(errs[i]) {
				continue
			}
			b.sinkResponseHandler.OnError(s)
		}
	}
	return nil
}
