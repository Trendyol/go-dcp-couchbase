package dcpcouchbase

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
	"github.com/prometheus/client_golang/prometheus"
)

type mockDcp struct {
	cfg            *dcpConfig.Dcp
	startFn        func()
	closeCalls     atomic.Int32
	commitCalls    atomic.Int32
	eventHandler   models.EventHandler
	metadata       md.Metadata
	collectors     []prometheus.Collector
	onCloseCollect bool
}

func (m *mockDcp) WaitUntilReady() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func (m *mockDcp) Start() {
	if m.startFn != nil {
		m.startFn()
	}
}

func (m *mockDcp) Close() {
	m.closeCalls.Add(1)
	if m.onCloseCollect {
		for _, c := range m.collectors {
			if cl, ok := c.(interface{ Close() }); ok {
				cl.Close()
			}
		}
	}
}
func (m *mockDcp) Commit()                                         { m.commitCalls.Add(1) }
func (m *mockDcp) GetConfig() *dcpConfig.Dcp                       { return m.cfg }
func (m *mockDcp) GetClient() dcpCouchbase.Client                  { return nil }
func (m *mockDcp) GetVersion() *dcpCouchbase.Version               { return nil }
func (m *mockDcp) SetEventHandler(h models.EventHandler)           { m.eventHandler = h }
func (m *mockDcp) SetSystemEventHandler(models.SystemEventHandler) {}
func (m *mockDcp) SetMetadata(meta md.Metadata)                    { m.metadata = meta }
func (m *mockDcp) SetMetricCollectors(c ...prometheus.Collector) {
	m.collectors = append(m.collectors, c...)
}

type mockCBClient struct {
	mu         sync.Mutex
	actions    []couchbase.CBActionDocument
	execFn     func(ctx context.Context, action *couchbase.CBActionDocument, cb func(error))
	closeCalls atomic.Int32
}

func (m *mockCBClient) Connect() error            { return nil }
func (m *mockCBClient) GetAgent() *gocbcore.Agent { return nil }
func (m *mockCBClient) CreatePath(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (m *mockCBClient) CreateDocument(context.Context, string, string, []byte, []byte, uint32, uint32, gocbcore.StoreCallback) error {
	return nil
}

func (m *mockCBClient) DeleteDocument(context.Context, string, string, []byte, *gocbcore.Cas, gocbcore.DeleteCallback) error {
	return nil
}

func (m *mockCBClient) DeletePath(context.Context, string, string, []byte, []byte, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (m *mockCBClient) ArrayAppend(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (m *mockCBClient) Increment(context.Context, string, string, []byte, uint64, uint64, *gocbcore.Cas, uint32, bool, gocbcore.CounterCallback) error {
	return nil
}

func (m *mockCBClient) Execute(ctx context.Context, action *couchbase.CBActionDocument, cb func(error)) {
	m.mu.Lock()
	m.actions = append(m.actions, *action)
	m.mu.Unlock()
	if m.execFn != nil {
		m.execFn(ctx, action, cb)
		return
	}
	cb(nil)
}
func (m *mockCBClient) Close() { m.closeCalls.Add(1) }

type failingInitHandler struct{ err error }

func (f failingInitHandler) OnInit(*couchbase.SinkResponseHandlerInitContext) error { return f.err }
func (failingInitHandler) OnSuccess(*couchbase.SinkResponseHandlerContext)          {}
func (failingInitHandler) OnError(*couchbase.SinkResponseHandlerContext)            {}

func baseConfig() *config.Config {
	return &config.Config{
		Couchbase: config.Couchbase{
			Hosts:               []string{"localhost:8091"},
			BucketName:          "target",
			ScopeName:           "_default",
			CollectionName:      "_default",
			BatchSizeLimit:      64,
			BatchTickerDuration: 50 * time.Millisecond,
			ConcurrentRequest:   2,
			CollectionMapping: map[string]string{
				"orders":      "shop.orders_default",
				"shop.orders": "shop.orders_qualified",
				"events":      "audit.events",
			},
		},
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{"localhost:8091"},
			BucketName: "src",
		},
	}
}

func TestCollectionMappingIndexAndDefaultMapper(t *testing.T) {
	idx := newCollectionMappingIndex(baseConfig().Couchbase)
	if s, c := idx.resolve("shop", "orders"); s != "shop" || c != "orders_qualified" {
		t.Fatalf("expected qualified precedence, got %s.%s", s, c)
	}
	if s, c := idx.resolve("other", "orders"); s != "shop" || c != "orders_default" {
		t.Fatalf("expected unqualified match, got %s.%s", s, c)
	}
	if s, c := idx.resolve("_default", "unknown"); s != "_default" || c != "_default" {
		t.Fatalf("expected default fallback, got %s.%s", s, c)
	}
	var nilIdx *collectionMappingIndex
	if s, c := nilIdx.resolve("a", "b"); s != config.DefaultScopeName || c != config.DefaultCollectionName {
		t.Fatalf("unexpected nil resolve: %s.%s", s, c)
	}

	a2 := couchbase.NewSetAction([]byte("k2"), []byte("v2"))
	a2.SetScopeName("custom")
	a3 := couchbase.NewSetAction([]byte("k3"), []byte("v3"))
	a3.SetScopeName("x").SetCollectionName("y")
	acts := []couchbase.CBActionDocument{
		couchbase.NewSetAction([]byte("k1"), []byte("v1")),
		a2,
		a3,
	}
	idx.applyToActions("shop", "orders", acts)
	if acts[0].ScopeName != "shop" || acts[0].CollectionName != "orders_qualified" ||
		acts[1].ScopeName != "custom" || acts[1].CollectionName != "orders_qualified" ||
		acts[2].ScopeName != "x" || acts[2].CollectionName != "y" {
		t.Fatalf("unexpected applied targets: %+v", acts)
	}

	// DefaultMapper handles mutation, deletion, expiration, unknown, and optional ListenerTrace.
	if got := DefaultMapper(couchbase.EventContext{
		ListenerTrace: defaultNoopListenerTrace,
		Event:         couchbase.NewMutateEvent([]byte("k"), []byte("v"), "_default", time.Now(), 0, 0, 0, 0),
	}); len(got) != 1 || got[0].Type != couchbase.Set {
		t.Fatalf("unexpected mutate mapping: %+v", got)
	}
	if got := DefaultMapper(couchbase.EventContext{
		Event: couchbase.NewDeleteEvent([]byte("k"), nil, "_default", time.Now(), 0, 0, 0, 0),
	}); len(got) != 1 || got[0].Type != couchbase.Delete {
		t.Fatalf("unexpected delete mapping: %+v", got)
	}
	if got := DefaultMapper(couchbase.EventContext{
		Event: couchbase.NewExpireEvent([]byte("k"), nil, "_default", time.Now(), 0, 0, 0, 0),
	}); len(got) != 1 || got[0].Type != couchbase.Delete {
		t.Fatalf("unexpected expire mapping: %+v", got)
	}
	if got := DefaultMapper(couchbase.EventContext{}); got != nil {
		t.Fatalf("expected nil for empty event, got %+v", got)
	}
}

func TestYAMLEnvExpansionAndNewConfig(t *testing.T) {
	t.Setenv("CB_TEST_PASS", "123456")
	t.Setenv("CB_TEST_BATCH", "512")
	t.Setenv("CB_TEST_EMPTY", "")
	t.Setenv("CB_TEST_NULL", "null")
	t.Setenv("CB_TEST_INJECT", "val\ninjected: true")

	dir := t.TempDir()
	path := filepath.Join(dir, "cfg.yml")
	content := `
hosts:
  - localhost:8091
username: user
password: ${CB_TEST_PASS}
bucketName: src
couchbase:
  hosts:
    - localhost:8091
  username: "${CB_TEST_INJECT}"
  password: ${CB_TEST_UNSET}
  bucketName: ${CB_TEST_NULL}
  scopeName: ${CB_TEST_EMPTY}
  batchSizeLimit: ${CB_TEST_BATCH}
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := newConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Dcp.Password != "123456" {
		t.Fatalf("expected password 123456, got %q", cfg.Dcp.Password)
	}
	if cfg.Couchbase.BatchSizeLimit != 512 {
		t.Fatalf("expected batchSizeLimit 512, got %d", cfg.Couchbase.BatchSizeLimit)
	}
	if cfg.Couchbase.Password != "${CB_TEST_UNSET}" {
		t.Fatalf("expected unset placeholder kept, got %q", cfg.Couchbase.Password)
	}
	if cfg.Couchbase.BucketName != "null" {
		t.Fatalf("expected unquoted null literal kept as string, got %q", cfg.Couchbase.BucketName)
	}
	if cfg.Couchbase.ScopeName != "" {
		t.Fatalf("expected empty env preserved, got %q", cfg.Couchbase.ScopeName)
	}
	if cfg.Couchbase.Username != "val\ninjected: true" {
		t.Fatalf("YAML AST injection protection failed: %q", cfg.Couchbase.Username)
	}

	if _, err := newConfig((*config.Config)(nil)); err == nil {
		t.Fatal("expected error for nil *config.Config")
	}
	if _, err := newConfig(12345); err == nil {
		t.Fatal("expected error for invalid config type")
	}
	if _, err := newConfig(filepath.Join(dir, "missing.yml")); err == nil {
		t.Fatal("expected error for missing file")
	}
	if _, err := newConfig(*baseConfig()); err != nil {
		t.Fatalf("expected value config.Config to load, got %v", err)
	}
}

func TestBuilderAndNewConnectorErrorsAndCleanup(t *testing.T) {
	b := NewConnectorBuilder(baseConfig()).
		SetLogger(slog.Default()).
		SetSinkResponseHandler(failingInitHandler{err: errors.New("boom")}).
		SetClient(&mockCBClient{}).
		SetMetadata(md.NewNoopMetadata(&dcpConfig.Dcp{Metadata: dcpConfig.Metadata{Type: dcpConfig.MetadataTypeNoop}}, 0)).
		SetMetadataFunc(func(dcpCouchbase.Client) md.Metadata {
			return md.NewNoopMetadata(&dcpConfig.Dcp{Metadata: dcpConfig.Metadata{Type: dcpConfig.MetadataTypeNoop}}, 0)
		}).
		SetMetricCollectors(prometheus.NewCounter(prometheus.CounterOpts{Name: "custom_c", Help: "h"})).
		SetBatchMapper(func(*models.Batch) [][]couchbase.CBActionDocument { return nil }).
		SetMapper(nil)

	if _, err := b.Build(); err == nil {
		t.Fatal("expected error for nil mapper")
	}

	// Partial build failure cleans up created dcp client.
	mdcp := &mockDcp{}
	_, err := newConnector(baseConfig(), connectorOptions{
		useDefaultMapper:    true,
		client:              &mockCBClient{},
		sinkResponseHandler: failingInitHandler{err: errors.New("init failed")},
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Config, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			mdcp.cfg = d
			return mdcp, nil
		},
	})
	if err == nil || mdcp.closeCalls.Load() != 1 {
		t.Fatalf("expected error and dcp cleanup: err=%v closes=%d", err, mdcp.closeCalls.Load())
	}

	// Custom metadata type normalized to noop when custom metadata is injected, and nil mdFunc fails cleanly.
	cfgCustomMD := baseConfig()
	cfgCustomMD.Dcp.Metadata.Type = "custom"
	mdcp2 := &mockDcp{}
	_, err = newConnector(cfgCustomMD, connectorOptions{
		useDefaultMapper: true,
		client:           &mockCBClient{},
		mdFunc:           func(dcpCouchbase.Client) md.Metadata { return nil },
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Config, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			if d.Metadata.Type != dcpConfig.MetadataTypeNoop {
				t.Errorf("expected noop metadata override, got %q", d.Metadata.Type)
			}
			mdcp2.cfg = d
			return mdcp2, nil
		},
	})
	if err == nil || mdcp2.closeCalls.Load() != 1 {
		t.Fatalf("expected error for nil mdFunc result and dcp cleanup: err=%v closes=%d", err, mdcp2.closeCalls.Load())
	}
}

func TestHandleBatchMappersAndLifecycle(t *testing.T) {
	mdcp := &mockDcp{onCloseCollect: true}
	cb := &mockCBClient{}
	var seenVbUUID gocbcore.VbUUID
	var seenDelBody string
	var seenTrace bool

	raw, err := newConnector(baseConfig(), connectorOptions{
		client: cb,
		md:     md.NewNoopMetadata(&dcpConfig.Dcp{Metadata: dcpConfig.Metadata{Type: dcpConfig.MetadataTypeNoop}}, 0),
		mapper: func(ctx couchbase.EventContext) []couchbase.CBActionDocument {
			seenTrace = ctx.ListenerTrace != nil
			if ctx.IsMutated {
				seenVbUUID = ctx.VbUuid
				return []couchbase.CBActionDocument{couchbase.NewSetAction(ctx.Key, ctx.Value)}
			}
			if ctx.IsDeleted {
				seenDelBody = string(ctx.Value)
				return []couchbase.CBActionDocument{couchbase.NewDeleteAction(ctx.Key)}
			}
			return nil // skip expiration
		},
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Config, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			mdcp.cfg = d
			return mdcp, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	conn := raw.(*connector)

	if conn.GetDcpClient() != nil || conn.GetTargetClient() == nil {
		t.Fatal("unexpected client accessors")
	}

	now := time.Now()
	batch := &models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, ScopeName: "shop", CollectionName: "orders", Key: []byte("k1"), Value: []byte("v1"), EventTime: now, Offset: models.EventOffset{SeqNo: 1, VbUUID: 99}},
			{Kind: models.BatchEventDeletion, ScopeName: "other", CollectionName: "orders", Key: []byte("k2"), Value: []byte("tomb"), EventTime: now, Offset: models.EventOffset{SeqNo: 2}},
			{Kind: models.BatchEventExpiration, ScopeName: "_default", CollectionName: "_default", Key: []byte("k3"), EventTime: now, Offset: models.EventOffset{SeqNo: 3}},
			{Kind: models.BatchEventKind(99), Key: []byte("k4"), EventTime: now, Offset: models.EventOffset{SeqNo: 4}},
		},
	}
	if err := conn.handleBatch(nil); err != nil {
		t.Fatal(err)
	}
	if err := conn.handleBatch(batch); err != nil {
		t.Fatal(err)
	}
	conn.processor.Drain()

	if !seenTrace || seenVbUUID != 99 || seenDelBody != "tomb" {
		t.Fatalf("seenTrace=%v seenVbUUID=%d seenDelBody=%q", seenTrace, seenVbUUID, seenDelBody)
	}
	if len(cb.actions) != 2 || cb.actions[0].CollectionName != "orders_qualified" || cb.actions[1].CollectionName != "orders_default" {
		t.Fatalf("unexpected actions: %+v", cb.actions)
	}
	if conn.processor.SnapshotMetrics().EventSkippedTotal != 2 {
		t.Fatalf("expected 2 skipped events, got %d", conn.processor.SnapshotMetrics().EventSkippedTotal)
	}
	_ = conn.GetMapperProcessLatencyMs()

	// Exercise BatchMapper fan-out + trailing extra entry warning + read-only slice clone.
	conn.mapper = nil
	conn.batchMapper = func(b *models.Batch) [][]couchbase.CBActionDocument {
		b.Items[0].Key = []byte("mutated-view")
		return [][]couchbase.CBActionDocument{
			{couchbase.NewSetAction([]byte("b1"), []byte("1")), couchbase.NewSetAction([]byte("b2"), []byte("2"))},
			nil,
			{couchbase.NewSetAction([]byte("ignored-trailing"), []byte("x"))},
		}
	}
	cb.actions = nil
	batch2 := &models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, CollectionName: "events", Key: []byte("orig"), EventTime: now, Offset: models.EventOffset{SeqNo: 10}},
			{Kind: models.BatchEventMutation, CollectionName: "events", Key: []byte("skip"), EventTime: now, Offset: models.EventOffset{SeqNo: 11}},
		},
	}
	if err := conn.handleBatch(batch2); err != nil {
		t.Fatal(err)
	}
	conn.processor.Drain()
	if string(batch2.Items[0].Key) != "orig" {
		t.Fatal("batch mapper mutated caller batch.Items")
	}
	if len(cb.actions) != 2 || cb.actions[0].ScopeName != "audit" || cb.actions[0].CollectionName != "events" {
		t.Fatalf("unexpected batchMapper actions: %+v", cb.actions)
	}

	// Start and Close cleanly (and double Start/Close are no-ops).
	conn.Start()
	conn.Start()
	conn.Close()
	conn.Close()

	var nilConn *connector
	nilConn.Start()
	nilConn.Close()
	if nilConn.GetDcpClient() != nil || nilConn.GetTargetClient() != nil || nilConn.GetMapperProcessLatencyMs() != 0 {
		t.Fatal("unexpected nil connector accessor")
	}
}

func TestDcpEventHandlerHooksAndFiniteDrainTimeout(t *testing.T) {
	var nilH *DcpEventHandler
	nilH.BeforeRebalanceStart()
	nilH.AfterRebalanceStart()
	nilH.BeforeRebalanceEnd()
	nilH.AfterRebalanceEnd()
	nilH.BeforeStreamStart()
	nilH.AfterStreamStart()
	nilH.BeforeStreamStop()
	nilH.AfterStreamStop()

	cfg := baseConfig()
	cfg.Dcp.Checkpoint.Type = "manual"
	var commits atomic.Int32
	proc, err := couchbase.NewProcessor(cfg, &mockCBClient{}, func() { commits.Add(1) }, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := &DcpEventHandler{processor: proc, isShuttingDown: func() bool { return false }}
	h.BeforeStreamStart()
	h.AfterStreamStart()
	h.BeforeRebalanceStart()
	h.AfterRebalanceStart()
	h.BeforeRebalanceEnd()
	h.AfterRebalanceEnd()
	h.BeforeStreamStop()
	h.AfterStreamStop()
	if !proc.IsStopping() {
		t.Fatal("expected stopping=true after BeforeStreamStop")
	}
	h.BeforeStreamStart()
	if proc.IsStopping() {
		t.Fatal("expected stopping=false after BeforeStreamStart")
	}
	proc.Close()

	// Finite mode drain timeout panics when shutdown timer fires on implicit completion.
	finCfg := baseConfig()
	finCfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
	finCfg.Couchbase.RequestTimeout = 50 * time.Millisecond
	blockClient := &mockCBClient{
		execFn: func(ctx context.Context, _ *couchbase.CBActionDocument, cb func(error)) {
			go func() {
				<-ctx.Done()
				cb(ctx.Err())
			}()
		},
	}
	var connRef *connector
	mdcp := &mockDcp{
		startFn: func() {
			_ = connRef.handleBatch(&models.Batch{
				Items: []models.BatchItem{
					{Kind: models.BatchEventMutation, Key: []byte("hang"), Value: []byte("v"), EventTime: time.Now(), Offset: models.EventOffset{SeqNo: 1}},
				},
			})
			connRef.beginShutdown()
		},
	}
	raw, err := newConnector(finCfg, connectorOptions{
		useDefaultMapper: true,
		client:           blockClient,
		newDcpClientFn: func(d *dcpConfig.Dcp, _ *config.Config, _ int64, _ *connector, _ connectorOptions) (dcp.Dcp, error) {
			mdcp.cfg = d
			return mdcp, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	connRef = raw.(*connector)
	connRef.shutdownDrainTimeout = 20 * time.Millisecond

	var panicked any
	func() {
		defer func() { panicked = recover() }()
		connRef.Start()
	}()
	if panicked == nil {
		t.Fatal("expected panic on finite-mode drain timeout")
	}
}
