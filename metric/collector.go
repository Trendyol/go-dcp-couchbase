package metric

import (
	"math"

	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/prometheus/client_golang/prometheus"
)

// Collector exposes Couchbase connector Prometheus metrics (21 metric families,
// preserving all 5 legacy v1.4.0 gauges without duplicating go-dcp metrics).
type Collector struct {
	processor                 *couchbase.Processor
	getMapperProcessLatencyMs func() int64

	processLatency               *prometheus.Desc
	processLatencySeconds        *prometheus.Desc
	mapperProcessLatency         *prometheus.Desc
	mapperDurationSeconds        *prometheus.Desc
	bulkRequestProcessLatency    *prometheus.Desc
	bulkRequestDurationSeconds   *prometheus.Desc
	bulkRequestSize              *prometheus.Desc
	bulkRequestByteSize          *prometheus.Desc
	batchInFlight                *prometheus.Desc
	opsInFlight                  *prometheus.Desc
	pipelinePendingAcks          *prometheus.Desc
	lastFlushTimestampSeconds    *prometheus.Desc
	bulkRequestTotal             *prometheus.Desc
	batchFlushTotal              *prometheus.Desc
	writeErrorTotal              *prometheus.Desc
	writeIgnoredTotal            *prometheus.Desc
	eventSkippedTotal            *prometheus.Desc
	pipelineSlotWaitTotal        *prometheus.Desc
	pipelineKeyConflictWaitTotal *prometheus.Desc
	rejectionLogTotal            *prometheus.Desc
	actionTotal                  *prometheus.Desc
}

func (s *Collector) Describe(ch chan<- *prometheus.Desc) {
	if s == nil {
		return
	}
	for _, d := range []*prometheus.Desc{
		s.processLatency,
		s.processLatencySeconds,
		s.mapperProcessLatency,
		s.mapperDurationSeconds,
		s.bulkRequestProcessLatency,
		s.bulkRequestDurationSeconds,
		s.bulkRequestSize,
		s.bulkRequestByteSize,
		s.batchInFlight,
		s.opsInFlight,
		s.pipelinePendingAcks,
		s.lastFlushTimestampSeconds,
		s.bulkRequestTotal,
		s.batchFlushTotal,
		s.writeErrorTotal,
		s.writeIgnoredTotal,
		s.eventSkippedTotal,
		s.pipelineSlotWaitTotal,
		s.pipelineKeyConflictWaitTotal,
		s.rejectionLogTotal,
		s.actionTotal,
	} {
		if d != nil {
			ch <- d
		}
	}
}

func emitConstMetric(
	ch chan<- prometheus.Metric,
	desc *prometheus.Desc,
	valueType prometheus.ValueType,
	val float64,
	labels ...string,
) {
	if desc == nil {
		return
	}
	if valueType == prometheus.CounterValue && (val < 0 || math.IsNaN(val) || math.IsInf(val, 0)) {
		logger.Log.Warn("skipping invalid prometheus counter metric", "desc", desc.String(), "value", val)
		return
	}
	m, err := prometheus.NewConstMetric(desc, valueType, val, labels...)
	if err != nil {
		logger.Log.Warn("failed to create prometheus metric", "error", err)
		return
	}
	ch <- m
}

func emitConstHistogram(ch chan<- prometheus.Metric, desc *prometheus.Desc, snap couchbase.HistogramSnapshot) {
	if desc == nil {
		return
	}
	if math.IsNaN(snap.Sum) || math.IsInf(snap.Sum, 0) || snap.Sum < 0 {
		logger.Log.Warn("skipping invalid prometheus histogram sum", "desc", desc.String(), "sum", snap.Sum)
		return
	}
	m, err := prometheus.NewConstHistogram(desc, snap.Count, snap.Sum, snap.Buckets)
	if err != nil {
		logger.Log.Warn("failed to create prometheus histogram", "error", err)
		return
	}
	ch <- m
}

func (s *Collector) Collect(ch chan<- prometheus.Metric) {
	if s == nil || s.processor == nil {
		return
	}
	snap := s.processor.SnapshotMetrics()

	mapperMs := snap.MapperLatencyMs
	if s.getMapperProcessLatencyMs != nil {
		mapperMs = s.getMapperProcessLatencyMs()
	}

	emitConstMetric(ch, s.processLatency, prometheus.GaugeValue, float64(snap.ProcessLatencyMs))
	emitConstHistogram(ch, s.processLatencySeconds, snap.ProcessLatencyHistogram)
	emitConstMetric(ch, s.mapperProcessLatency, prometheus.GaugeValue, float64(mapperMs))
	emitConstHistogram(ch, s.mapperDurationSeconds, snap.MapperDurationHistogram)
	emitConstMetric(ch, s.bulkRequestProcessLatency, prometheus.GaugeValue, float64(snap.BulkRequestProcessLatencyMs))
	emitConstHistogram(ch, s.bulkRequestDurationSeconds, snap.BulkRequestDurationHistogram)
	emitConstMetric(ch, s.bulkRequestSize, prometheus.GaugeValue, float64(snap.BulkRequestSize))
	emitConstMetric(ch, s.bulkRequestByteSize, prometheus.GaugeValue, float64(snap.BulkRequestByteSize))
	emitConstMetric(ch, s.batchInFlight, prometheus.GaugeValue, float64(snap.BatchInFlight))
	emitConstMetric(ch, s.opsInFlight, prometheus.GaugeValue, float64(snap.OpsInFlight))
	emitConstMetric(ch, s.pipelinePendingAcks, prometheus.GaugeValue, float64(snap.PipelinePendingAcks))
	emitConstMetric(ch, s.lastFlushTimestampSeconds, prometheus.GaugeValue, snap.LastFlushTimestampSec)

	emitConstMetric(ch, s.bulkRequestTotal, prometheus.CounterValue, float64(snap.BulkRequestSuccessTotal), "success")
	emitConstMetric(ch, s.bulkRequestTotal, prometheus.CounterValue, float64(snap.BulkRequestErrorTotal), "error")

	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushSizeTotal), "size")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushBytesTotal), "bytes")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushBatchEndTotal), "batch_end")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushTickerTotal), "ticker")
	emitConstMetric(ch, s.batchFlushTotal, prometheus.CounterValue, float64(snap.BatchFlushShutdownTotal), "shutdown")

	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorTimeoutTotal), "timeout")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorTempFailTotal), "temp_fail")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorCasMismatchTotal), "cas_mismatch")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorDocTooBigTotal), "doc_too_big")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorSubdocTotal), "subdoc")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorAuthTotal), "auth")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorCanceledTotal), "canceled")
	emitConstMetric(ch, s.writeErrorTotal, prometheus.CounterValue, float64(snap.ErrorOtherTotal), "other")

	emitConstMetric(ch, s.writeIgnoredTotal, prometheus.CounterValue, float64(snap.IgnoredKeyNotFoundTotal), "key_not_found")
	emitConstMetric(ch, s.writeIgnoredTotal, prometheus.CounterValue, float64(snap.IgnoredPathNotFoundTotal), "subdoc_path_not_found")
	emitConstMetric(ch, s.writeIgnoredTotal, prometheus.CounterValue, float64(snap.IgnoredBadMultiTotal), "subdoc_bad_multi")
	emitConstMetric(ch, s.writeIgnoredTotal, prometheus.CounterValue, float64(snap.IgnoredMultiDeletedTotal), "subdoc_multi_deleted")

	emitConstMetric(ch, s.eventSkippedTotal, prometheus.CounterValue, float64(snap.EventSkippedTotal))
	emitConstMetric(ch, s.pipelineSlotWaitTotal, prometheus.CounterValue, float64(snap.PipelineSlotWaitTotal))
	emitConstMetric(ch, s.pipelineKeyConflictWaitTotal, prometheus.CounterValue, float64(snap.PipelineKeyConflictWaitTotal))
	emitConstMetric(ch, s.rejectionLogTotal, prometheus.CounterValue, float64(snap.RejectionLogSuccessTotal), "success")
	emitConstMetric(ch, s.rejectionLogTotal, prometheus.CounterValue, float64(snap.RejectionLogErrorTotal), "error")

	for _, act := range snap.Actions {
		emitConstMetric(ch, s.actionTotal, prometheus.CounterValue, float64(act.Count), act.Result, act.ActionType, act.Collection)
	}
}

func newDesc(subsystem, name, help string, labels ...string) *prometheus.Desc {
	if labels == nil {
		labels = []string{}
	}
	return prometheus.NewDesc(prometheus.BuildFQName(helpers.Name, subsystem, name), help, labels, nil)
}

// NewMetricCollector builds a Prometheus collector preserving the original constructor signature.
func NewMetricCollector(processor *couchbase.Processor, getMapperProcessLatencyMs func() int64) *Collector {
	c := &Collector{
		processor:                 processor,
		getMapperProcessLatencyMs: getMapperProcessLatencyMs,
	}
	c.initLatencyAndGaugeDescs()
	c.initCounterDescs()
	return c
}

func (s *Collector) initLatencyAndGaugeDescs() {
	s.processLatency = newDesc(
		"couchbase_connector_latency_ms",
		"current",
		"Latest end-to-end connector latency from Couchbase event time to target KV batch completion in milliseconds.",
	)
	s.processLatencySeconds = newDesc(
		"couchbase_connector_latency",
		"seconds",
		"Histogram of end-to-end connector latency from Couchbase event time to target KV batch completion in seconds.",
	)
	s.mapperProcessLatency = newDesc(
		"couchbase_connector_mapper_latency_ms",
		"current",
		"Latest mapper execution duration in milliseconds.",
	)
	s.mapperDurationSeconds = newDesc(
		"couchbase_connector_mapper_duration",
		"seconds",
		"Histogram of micro-batch mapper execution duration in seconds.",
	)
	s.bulkRequestProcessLatency = newDesc(
		"couchbase_connector_bulk_request_process_latency_ms",
		"current",
		"Duration of the latest target Couchbase batch flush in milliseconds.",
	)
	s.bulkRequestDurationSeconds = newDesc(
		"couchbase_connector_bulk_request_duration",
		"seconds",
		"Histogram of target Couchbase batch flush duration in seconds.",
	)
	s.bulkRequestSize = newDesc(
		"couchbase_connector_bulk_request_size",
		"current",
		"Number of KV actions in the latest target Couchbase batch flush.",
	)
	s.bulkRequestByteSize = newDesc(
		"couchbase_connector_bulk_request_byte_size",
		"current",
		"Estimated payload size in bytes of the latest target Couchbase batch flush.",
	)
	s.batchInFlight = newDesc(
		"couchbase_connector_batch_in_flight",
		"current",
		"Current number of target Couchbase batch flushes in flight.",
	)
	s.opsInFlight = newDesc(
		"couchbase_connector_ops_in_flight",
		"current",
		"Current number of active target Couchbase KV operations in flight.",
	)
	s.pipelinePendingAcks = newDesc(
		"couchbase_connector_pipeline_pending_acks",
		"current",
		"Current FIFO offset acknowledgment queue depth in the concurrent pipeline.",
	)
	s.lastFlushTimestampSeconds = newDesc(
		"couchbase_connector_last_flush_timestamp",
		"seconds",
		"Unix timestamp in seconds of the most recent successful target batch flush (0 before first success).",
	)
}

func (s *Collector) initCounterDescs() {
	s.bulkRequestTotal = newDesc(
		"couchbase_connector_bulk_request",
		"total",
		"Total target Couchbase batch flush requests completed by outcome.",
		"result",
	)
	s.batchFlushTotal = newDesc(
		"couchbase_connector_batch_flush",
		"total",
		"Total target Couchbase batches flushed by trigger reason.",
		"reason",
	)
	s.writeErrorTotal = newDesc(
		"couchbase_connector_write_error",
		"total",
		"Total failed target Couchbase KV operations classified by error reason.",
		"reason",
	)
	s.writeIgnoredTotal = newDesc(
		"couchbase_connector_write_ignored",
		"total",
		"Total benign target Couchbase KV errors treated as success (not found / missing subdoc path).",
		"reason",
	)
	s.eventSkippedTotal = newDesc(
		"couchbase_connector_event_skipped",
		"total",
		"Total DCP events discarded by the mapper or with an unknown event kind.",
	)
	s.pipelineSlotWaitTotal = newDesc(
		"couchbase_connector_pipeline_slot_wait",
		"total",
		"Total times the concurrent pipeline waited for a free in-flight flush slot.",
	)
	s.pipelineKeyConflictWaitTotal = newDesc(
		"couchbase_connector_pipeline_key_conflict_wait",
		"total",
		"Total times the concurrent pipeline waited on an in-flight (scope, collection, key) ordering conflict.",
	)
	s.rejectionLogTotal = newDesc(
		"couchbase_connector_rejection_log",
		"total",
		"Total dead-letter documents handled by RejectionLogSinkResponseHandler by outcome.",
		"result",
	)
	s.actionTotal = newDesc(
		"couchbase_connector_action",
		"total",
		"Total target Couchbase KV actions processed by outcome, action type, and target collection.",
		"result", "action_type", "collection",
	)
}
