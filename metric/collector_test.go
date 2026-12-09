package metric

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/prometheus/client_golang/prometheus"
)

type stubClient struct{}

func (stubClient) Connect() error            { return nil }
func (stubClient) GetAgent() *gocbcore.Agent { return nil }
func (stubClient) CreatePath(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (stubClient) CreateDocument(context.Context, string, string, []byte, []byte, uint32, uint32, gocbcore.StoreCallback) error {
	return nil
}

func (stubClient) DeleteDocument(context.Context, string, string, []byte, *gocbcore.Cas, gocbcore.DeleteCallback) error {
	return nil
}

func (stubClient) DeletePath(context.Context, string, string, []byte, []byte, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (stubClient) ArrayAppend(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (stubClient) Increment(context.Context, string, string, []byte, uint64, uint64, *gocbcore.Cas, uint32, bool, gocbcore.CounterCallback) error {
	return nil
}

func (stubClient) Execute(_ context.Context, _ *couchbase.CBActionDocument, cb func(error)) { cb(nil) }
func (stubClient) Close()                                                                   {}

func TestCollectorPedanticRegistry21Families(t *testing.T) {
	cfg := &config.Config{
		Couchbase: config.Couchbase{
			Hosts:             []string{"localhost:8091"},
			BucketName:        "target",
			ConcurrentRequest: 1,
		},
	}
	rl := couchbase.NewRejectionLogSinkResponseHandler()
	proc, err := couchbase.NewProcessor(cfg, stubClient{}, nil, rl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer proc.Close()

	proc.RecordMapperDuration(7 * time.Millisecond)
	proc.RecordSkippedEvents(2)
	proc.ProcessBatch(1, func(int) (time.Time, []couchbase.CBActionDocument) {
		return time.Now().Add(-5 * time.Millisecond), []couchbase.CBActionDocument{
			couchbase.NewSetAction([]byte("doc-1"), []byte(`{"ok":true}`)),
		}
	}, func() {}, nil)

	collector := NewMetricCollector(proc, func() int64 { return 42 })
	reg := prometheus.NewPedanticRegistry()
	if err := reg.Register(collector); err != nil {
		t.Fatalf("pedantic register failed: %v", err)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("pedantic gather failed: %v", err)
	}

	expected := []string{
		"cbgo_couchbase_connector_latency_ms_current",
		"cbgo_couchbase_connector_latency_seconds",
		"cbgo_couchbase_connector_mapper_latency_ms_current",
		"cbgo_couchbase_connector_mapper_duration_seconds",
		"cbgo_couchbase_connector_bulk_request_process_latency_ms_current",
		"cbgo_couchbase_connector_bulk_request_duration_seconds",
		"cbgo_couchbase_connector_bulk_request_size_current",
		"cbgo_couchbase_connector_bulk_request_byte_size_current",
		"cbgo_couchbase_connector_batch_in_flight_current",
		"cbgo_couchbase_connector_ops_in_flight_current",
		"cbgo_couchbase_connector_pipeline_pending_acks_current",
		"cbgo_couchbase_connector_last_flush_timestamp_seconds",
		"cbgo_couchbase_connector_bulk_request_total",
		"cbgo_couchbase_connector_batch_flush_total",
		"cbgo_couchbase_connector_write_error_total",
		"cbgo_couchbase_connector_write_ignored_total",
		"cbgo_couchbase_connector_event_skipped_total",
		"cbgo_couchbase_connector_pipeline_slot_wait_total",
		"cbgo_couchbase_connector_pipeline_key_conflict_wait_total",
		"cbgo_couchbase_connector_rejection_log_total",
		"cbgo_couchbase_connector_action_total",
	}

	got := make(map[string]float64, len(families))
	for _, f := range families {
		name := f.GetName()
		if len(f.GetMetric()) > 0 && f.GetMetric()[0].GetGauge() != nil {
			got[name] = f.GetMetric()[0].GetGauge().GetValue()
		} else {
			got[name] = 0
		}
	}
	if len(families) != len(expected) {
		t.Fatalf("expected %d metric families, got %d: %v", len(expected), len(families), got)
	}
	for _, name := range expected {
		if _, ok := got[name]; !ok {
			t.Errorf("missing expected metric family %q", name)
		}
	}
	for _, forbidden := range []string{
		"cbgo_couchbase_connector_dcp_event_total",
		"cbgo_couchbase_connector_checkpoint_commit_total",
		"cbgo_couchbase_connector_checkpoint_commit_duration_seconds",
	} {
		if _, ok := got[forbidden]; ok {
			t.Errorf("forbidden duplicate go-dcp metric %q emitted", forbidden)
		}
	}
	if got["cbgo_couchbase_connector_mapper_latency_ms_current"] != 42 {
		t.Fatalf("expected custom mapper latency callback 42, got %v", got["cbgo_couchbase_connector_mapper_latency_ms_current"])
	}
}

func TestCollectorNilAndInvalidMetricGuards(t *testing.T) {
	var nilCol *Collector
	descCh := make(chan *prometheus.Desc, 4)
	metCh := make(chan prometheus.Metric, 4)
	nilCol.Describe(descCh)
	nilCol.Collect(metCh)
	NewMetricCollector(nil, nil).Collect(metCh)

	d := newDesc("test", "sample", "help")
	emitConstMetric(metCh, nil, prometheus.CounterValue, 1)
	emitConstMetric(metCh, d, prometheus.CounterValue, -1)
	emitConstMetric(metCh, d, prometheus.CounterValue, math.NaN())
	emitConstMetric(metCh, d, prometheus.CounterValue, math.Inf(1))
	emitConstHistogram(metCh, nil, couchbase.HistogramSnapshot{})
	emitConstHistogram(metCh, d, couchbase.HistogramSnapshot{Sum: -1})
	emitConstHistogram(metCh, d, couchbase.HistogramSnapshot{Sum: math.NaN()})
	if len(metCh) != 0 {
		t.Fatalf("expected invalid metrics to be dropped, got %d", len(metCh))
	}
}
