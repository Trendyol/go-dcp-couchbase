package couchbase

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-couchbase/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

type fakeClient struct {
	connectErr error
	execFn     func(ctx context.Context, action *CBActionDocument, cb func(error))
	closeCalls atomic.Int32
	execCalls  atomic.Int32
}

func (f *fakeClient) Connect() error            { return f.connectErr }
func (f *fakeClient) GetAgent() *gocbcore.Agent { return nil }
func (f *fakeClient) CreatePath(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (f *fakeClient) CreateDocument(context.Context, string, string, []byte, []byte, uint32, uint32, gocbcore.StoreCallback) error {
	return nil
}

func (f *fakeClient) DeleteDocument(context.Context, string, string, []byte, *gocbcore.Cas, gocbcore.DeleteCallback) error {
	return nil
}

func (f *fakeClient) DeletePath(context.Context, string, string, []byte, []byte, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (f *fakeClient) ArrayAppend(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (f *fakeClient) Increment(context.Context, string, string, []byte, uint64, uint64, *gocbcore.Cas, uint32, bool, gocbcore.CounterCallback) error {
	return nil
}

func (f *fakeClient) Execute(ctx context.Context, action *CBActionDocument, cb func(error)) {
	f.execCalls.Add(1)
	if f.execFn != nil {
		f.execFn(ctx, action, cb)
		return
	}
	cb(nil)
}
func (f *fakeClient) Close() { f.closeCalls.Add(1) }

type testSinkHandler struct {
	initErr    error
	onInit     func(*SinkResponseHandlerInitContext) error
	onSuccess  func(*SinkResponseHandlerContext)
	onError    func(*SinkResponseHandlerContext)
	closeCalls atomic.Int32
	initCalls  atomic.Int32
	okCalls    atomic.Int32
	errCalls   atomic.Int32
}

func (h *testSinkHandler) OnInit(ctx *SinkResponseHandlerInitContext) error {
	h.initCalls.Add(1)
	if h.onInit != nil {
		return h.onInit(ctx)
	}
	return h.initErr
}

func (h *testSinkHandler) OnSuccess(ctx *SinkResponseHandlerContext) {
	h.okCalls.Add(1)
	if h.onSuccess != nil {
		h.onSuccess(ctx)
	}
}

func (h *testSinkHandler) OnError(ctx *SinkResponseHandlerContext) {
	h.errCalls.Add(1)
	if h.onError != nil {
		h.onError(ctx)
	}
}
func (h *testSinkHandler) Close() { h.closeCalls.Add(1) }

func newProcConfig(concurrent int, cpType string) *config.Config {
	cfg := &config.Config{
		Couchbase: config.Couchbase{
			Hosts:               []string{"localhost:8091"},
			BucketName:          "target",
			ScopeName:           "_default",
			CollectionName:      "_default",
			BatchSizeLimit:      8,
			BatchByteSizeLimit:  "1mb",
			BatchTickerDuration: 50 * time.Millisecond,
			ConcurrentRequest:   concurrent,
			MaxInflightRequests: 16,
			RequestTimeout:      2 * time.Second,
		},
		Dcp: dcpConfig.Dcp{
			Checkpoint: dcpConfig.Checkpoint{Type: cpType},
		},
	}
	return cfg
}

func TestDocumentAndEventHelpers(t *testing.T) {
	now := time.Now()
	mut := NewMutateEvent([]byte("k"), []byte("v"), "orders", now, 1, 2, 3, 4)
	if !mut.IsMutated || mut.IsDeleted || mut.IsExpired || mut.SeqNo != 3 || mut.RevNo != 4 {
		t.Fatalf("unexpected mutate event: %+v", mut)
	}
	del := NewDeleteEvent([]byte("k"), []byte("tomb"), "orders", now, 5, 6, 7, 8)
	if !del.IsDeleted || string(del.Value) != "tomb" {
		t.Fatalf("unexpected delete event: %+v", del)
	}
	exp := NewExpireEvent([]byte("k"), []byte("old"), "orders", now, 9, 10, 11, 12)
	if !exp.IsExpired || string(exp.Value) != "old" {
		t.Fatalf("unexpected expire event: %+v", exp)
	}

	var nilDoc *CBActionDocument
	if nilDoc.EffectiveSize() != 0 {
		t.Fatal("expected 0 for nil doc")
	}
	d := NewSetAction([]byte("k1"), []byte("val"))
	d.SetCas(42)
	d.SetExpiry(60)
	d.SetPreserveExpiry(true)
	d.SetDisableAutoCreate(true)
	d.SetDocumentFlags(123).SetScopeName("shop").SetCollectionName("orders")
	if *d.Cas != 42 || d.Expiry != 60 || !d.PreserveExpiry || !d.DisableAutoCreate ||
		d.DocumentFlags != 123 || d.ScopeName != "shop" || d.CollectionName != "orders" || d.EffectiveSize() != 5 {
		t.Fatalf("unexpected set action: %+v", d)
	}

	unsized := CBActionDocument{
		ID:         []byte("ab"),
		Path:       []byte("cd"),
		Source:     []byte("ef"),
		PathValues: []PathValue{{[]byte("p"), []byte("vv")}},
		SubDocOps:  []gocbcore.SubDocOp{{Path: "q", Value: []byte("www")}},
	}
	if unsized.EffectiveSize() != 13 {
		t.Fatalf("expected EffectiveSize=13, got %d", unsized.EffectiveSize())
	}

	multiOps := NewMultiMutateInActionWithOps([]byte("k"), []gocbcore.SubDocOp{{Path: "a", Value: []byte("1")}})
	if NewDeleteAction([]byte("k")).Type != Delete ||
		NewMutateInAction([]byte("k"), []byte("p"), []byte("1")).Type != MutateIn ||
		NewDeletePathAction([]byte("k"), []byte("p")).Type != DeletePath ||
		NewIncrementAction([]byte("k"), 1, 2).Type != Increment ||
		NewArrayAppendAction([]byte("k"), []byte("p"), []byte("1")).Type != ArrayAppend ||
		multiOps.EffectiveSize() != 3 {
		t.Fatal("action constructor mismatch")
	}
}

func TestClientAndTargetClientGuards(t *testing.T) {
	var nilCli *client
	if nilCli.GetAgent() != nil {
		t.Fatal("expected nil agent on nil client")
	}
	nilCli.Close()

	unconfigured := NewClient(nil)
	if err := unconfigured.Connect(); err == nil {
		t.Fatal("expected error for nil config")
	}

	raw := NewClient(&config.Couchbase{ScopeName: "s1", CollectionName: "c1", Hosts: []string{"couchbase://u:pw@h:8091"}})
	if raw.GetAgent() != nil {
		t.Fatal("expected nil agent before Connect")
	}
	if subdocFlagsForAction(false) != memd.SubdocDocFlagMkDoc || subdocFlagsForAction(true) != memd.SubdocDocFlagNone {
		t.Fatal("unexpected subdoc flags")
	}
	sc, col := raw.(*client).resolveScopeCollection(&CBActionDocument{})
	if sc != "s1" || col != "c1" {
		t.Fatalf("got (%q,%q)", sc, col)
	}
	sc, col = raw.(*client).resolveScopeCollection(&CBActionDocument{ScopeName: "ovS", CollectionName: "ovC"})
	if sc != "ovS" || col != "ovC" {
		t.Fatalf("got (%q,%q)", sc, col)
	}

	// Execute nil action & every action type against disconnected client should report error cleanly via callback.
	ctx := context.Background()
	var gotErr error
	raw.Execute(ctx, nil, func(err error) { gotErr = err })
	if gotErr == nil {
		t.Fatal("expected error for nil action")
	}
	for _, act := range []CBActionDocument{
		NewSetAction([]byte("k"), []byte("v")),
		NewMutateInAction([]byte("k"), []byte("p"), []byte("v")),
		NewMultiMutateInAction([]byte("k"), []PathValue{{[]byte("p"), []byte("v")}}),
		NewArrayAppendAction([]byte("k"), []byte("p"), []byte("v")),
		NewDeletePathAction([]byte("k"), []byte("p")),
		NewDeleteAction([]byte("k")),
		NewIncrementAction([]byte("k"), 0, 1),
		{ID: []byte("k"), Type: CbAction("Bogus")},
	} {
		act.SetCas(7)
		var cbErr error
		raw.Execute(ctx, &act, func(err error) { cbErr = err })
		if cbErr == nil {
			t.Errorf("expected error for disconnected Execute(%s)", act.Type)
		}
	}
	if err := raw.(*client).CreateMultiPath(ctx, "s", "c", []byte("k"), []PathValue{{[]byte("p"), []byte("v")}}, memd.SubdocDocFlagMkDoc, nil, 0, false, nil); err == nil {
		t.Fatal("expected error from CreateMultiPath on disconnected client")
	}
	raw.Close()
	raw.Close() // idempotent

	tc := NewTargetClient(&config.Config{Couchbase: config.Couchbase{ScopeName: "shop", CollectionName: "orders"}}, raw)
	if err := tc.Get(ctx, []byte("k"), func(*GetResult, error) {}); err == nil {
		t.Fatal("expected error from disconnected TargetClient.Get")
	}
	ctc, ok := tc.(CollectionTargetClient)
	if !ok {
		t.Fatal("expected NewTargetClient to implement CollectionTargetClient")
	}
	if err := ctc.GetFrom(ctx, "", "", []byte("k"), func(*GetResult, error) {}); err == nil {
		t.Fatal("expected error from disconnected GetFrom")
	}
	var nilTC *targetClient
	if err := nilTC.GetFrom(ctx, "s", "c", []byte("k"), nil); err == nil {
		t.Fatal("expected error for nil targetClient")
	}
	bindOpCancel(context.Background(), nil, nil)
}

func TestMetricClassificationAndOverflow(t *testing.T) {
	for _, tc := range []struct {
		code memd.StatusCode
		want string
	}{
		{memd.StatusKeyNotFound, "key_not_found"},
		{memd.StatusSubDocPathNotFound, "subdoc_path_not_found"},
		{memd.StatusSubDocBadMulti, "subdoc_bad_multi"},
		{memd.StatusSubDocMultiPathFailureDeleted, "subdoc_multi_deleted"},
	} {
		got, ok := classifyIgnoredKVStatus(&gocbcore.KeyValueError{StatusCode: tc.code})
		if !ok || got != tc.want {
			t.Errorf("classifyIgnoredKVStatus(%v)=(%q,%v) want (%q,true)", tc.code, got, ok, tc.want)
		}
	}
	if _, ok := classifyIgnoredKVStatus(errors.New("boom")); ok {
		t.Fatal("unexpected ignored status")
	}

	errCases := []struct {
		err  error
		want string
	}{
		{nil, ""},
		{context.Canceled, errReasonCanceled},
		{gocbcore.ErrRequestCanceled, errReasonCanceled},
		{context.DeadlineExceeded, errReasonTimeout},
		{gocbcore.ErrTimeout, errReasonTimeout},
		{gocbcore.ErrAuthenticationFailure, errReasonAuth},
		{gocbcore.ErrCasMismatch, errReasonCas},
		{gocbcore.ErrValueTooLarge, errReasonDocTooBig},
		{gocbcore.ErrTemporaryFailure, errReasonTempFail},
		{gocbcore.ErrBusy, errReasonTempFail},
		{gocbcore.ErrOverload, errReasonTempFail},
		{gocbcore.ErrDocumentLocked, errReasonTempFail},
		{&gocbcore.KeyValueError{StatusCode: memd.StatusKeyExists}, errReasonCas},
		{&gocbcore.KeyValueError{StatusCode: memd.StatusTooBig}, errReasonDocTooBig},
		{&gocbcore.KeyValueError{StatusCode: memd.StatusOutOfMemory}, errReasonTempFail},
		{&gocbcore.KeyValueError{StatusCode: memd.StatusAccessError}, errReasonAuth},
		{&gocbcore.KeyValueError{StatusCode: memd.StatusSubDocPathExists}, errReasonSubdoc},
		{&gocbcore.KeyValueError{StatusCode: memd.StatusInternalError}, errReasonOther},
		{errors.New("misc"), errReasonOther},
	}
	for _, tc := range errCases {
		if got := classifyKVError(tc.err); got != tc.want {
			t.Errorf("classifyKVError(%v)=%q want %q", tc.err, got, tc.want)
		}
	}

	fc := &fakeClient{}
	proc, err := NewProcessor(newProcConfig(1, "auto"), fc, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer proc.Close()

	// Exercise bounded actionCounters overflow into __other__.
	acts := make([]CBActionDocument, maxTrackedActionLabels+10)
	flags := make([]bool, len(acts))
	for i := range acts {
		acts[i] = NewSetAction([]byte("k"), []byte("v"))
		acts[i].ScopeName = "s"
		acts[i].CollectionName = fmt.Sprintf("c%d", i)
		flags[i] = true
	}
	proc.recordBatchActions(acts, flags)
	snap := proc.SnapshotMetrics()
	foundOther := false
	for _, a := range snap.Actions {
		if a.Collection == overflowCollectionLabel {
			foundOther = true
		}
	}
	if !foundOther {
		t.Fatal("expected overflow collection __other__ in action metrics")
	}

	proc.RecordMapperDuration(12 * time.Millisecond)
	proc.RecordSkippedEvents(3)
	if proc.GetMapperLatencyMs() < 12 {
		t.Fatalf("expected mapper latency >=12ms, got %d", proc.GetMapperLatencyMs())
	}
	if proc.GetMetric() == nil {
		t.Fatal("expected non-nil GetMetric")
	}
	var nilProc *Processor
	nilProc.RecordMapperDuration(time.Second)
	nilProc.RecordSkippedEvents(1)
	if nilProc.GetMapperLatencyMs() != 0 || nilProc.GetMetric() == nil {
		t.Fatal("unexpected nil processor metric behavior")
	}
	_ = nilProc.SnapshotMetrics()
}

func TestRejectionLogSinkResponseHandler(t *testing.T) {
	h := NewRejectionLogSinkResponseHandler()
	if err := h.OnInit(nil); err == nil {
		t.Fatal("expected error for nil init context")
	}
	if err := h.OnInit(&SinkResponseHandlerInitContext{}); err == nil {
		t.Fatal("expected error when primary client is nil for same bucket")
	}

	// Uninitialized OnError must panic and increment error counter.
	uninit := NewRejectionLogSinkResponseHandler()
	act := NewSetAction([]byte("k1"), []byte("payload"))
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on uninitialized OnError")
			}
		}()
		uninit.OnError(&SinkResponseHandlerContext{Action: &act, Err: errors.New("boom")})
	}()
	if ok, errs := uninit.SnapshotRejectionMetrics(); ok != 0 || errs != 1 {
		t.Fatalf("got (%d,%d)", ok, errs)
	}

	// Same-bucket reuse writes dead-letter doc and does NOT close primary client.
	var written []CBActionDocument
	primary := &fakeClient{
		execFn: func(_ context.Context, a *CBActionDocument, cb func(error)) {
			written = append(written, *a)
			cb(nil)
		},
	}
	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()

	cfg := config.Couchbase{
		BucketName:     "target",
		ScopeName:      "shop",
		CollectionName: "orders",
		RequestTimeout: time.Second,
		RejectionLog: config.RejectionLog{
			ScopeName:      "_default",
			CollectionName: "rejects",
			KeyPrefix:      "rej::",
			Expiry:         300,
			IncludeSource:  true,
		},
	}
	if err := h.OnInit(&SinkResponseHandlerInitContext{Context: baseCtx, Client: primary, Config: cfg}); err != nil {
		t.Fatal(err)
	}
	h.OnSuccess(&SinkResponseHandlerContext{Action: &act})
	h.OnError(nil)

	longID := []byte(strings.Repeat("é", 200))
	bigErr := errors.New("dial couchbase://u:topsecret@cb:8091 " + strings.Repeat("x", maxRejectionErrorBytes+100))
	bigSrc := []byte(strings.Repeat("a", maxRejectionSrcBytes+10))
	a1 := NewSetAction(longID, bigSrc)
	h.OnError(&SinkResponseHandlerContext{Action: &a1, Err: bigErr})

	binAct := NewSetAction([]byte("bin-key"), []byte{0xff, 0xfe, 0xfd})
	h.OnError(&SinkResponseHandlerContext{Action: &binAct, Err: errors.New("bad")})

	if len(written) != 2 {
		t.Fatalf("expected 2 rejection writes, got %d", len(written))
	}
	if len(written[0].ID) > maxCouchbaseKeyBytes {
		t.Fatalf("key exceeded 250 bytes: %d", len(written[0].ID))
	}
	if written[0].ScopeName != "_default" || written[0].CollectionName != "rejects" || written[0].Expiry != 300 {
		t.Fatalf("unexpected target metadata: %+v", written[0])
	}
	var rec1 rejectionRecord
	if err := json.Unmarshal(written[0].Source, &rec1); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rec1.Error, "topsecret") || !rec1.ErrorTrunc || !rec1.SourceTrunc || rec1.Scope != "shop" || rec1.Collection != "orders" {
		t.Fatalf("unexpected rec1: %+v", rec1)
	}
	var rec2 rejectionRecord
	if err := json.Unmarshal(written[1].Source, &rec2); err != nil {
		t.Fatal(err)
	}
	if rec2.SourceBase64 != base64.StdEncoding.EncodeToString([]byte{0xff, 0xfe, 0xfd}) {
		t.Fatalf("unexpected base64 source: %q", rec2.SourceBase64)
	}
	if ok, errs := h.SnapshotRejectionMetrics(); ok != 2 || errs != 0 {
		t.Fatalf("got (%d,%d)", ok, errs)
	}
	h.Close()
	if primary.closeCalls.Load() != 0 {
		t.Fatal("same-bucket handler must NOT close primary client")
	}

	// Base context cancellation cancels in-flight rejection write.
	cancelBase()
	blocked := &fakeClient{
		execFn: func(ctx context.Context, _ *CBActionDocument, cb func(error)) {
			cb(ctx.Err())
		},
	}
	h.client = blocked
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on dead-letter write error")
			}
		}()
		h.OnError(&SinkResponseHandlerContext{Action: &binAct, Err: errors.New("orig")})
	}()

	// Dedicated bucket opens & closes its own client.
	dedicated := &fakeClient{}
	hDed := NewRejectionLogSinkResponseHandler()
	hDed.newClientFn = func(*config.Couchbase) Client { return dedicated }
	cfgDed := cfg.Clone()
	cfgDed.RejectionLog.BucketName = "dlq-bucket"
	if err := hDed.OnInit(&SinkResponseHandlerInitContext{Client: primary, Config: cfgDed}); err != nil {
		t.Fatal(err)
	}
	hDed.Close()
	if dedicated.closeCalls.Load() != 1 {
		t.Fatalf("expected dedicated client closed once, got %d", dedicated.closeCalls.Load())
	}

	// Dedicated connect failure returns error.
	hFail := NewRejectionLogSinkResponseHandler()
	hFail.newClientFn = func(*config.Couchbase) Client { return &fakeClient{connectErr: errors.New("conn refused")} }
	if err := hFail.OnInit(&SinkResponseHandlerInitContext{Client: primary, Config: cfgDed}); err == nil {
		t.Fatal("expected connect error")
	}

	var nilH *RejectionLogSinkResponseHandler
	nilH.Close()
	if ok, errs := nilH.SnapshotRejectionMetrics(); ok != 0 || errs != 0 {
		t.Fatal("expected 0,0 for nil handler")
	}
	if s, tr := truncateUTF8("abc", 0); s != "" || !tr {
		t.Fatalf("unexpected truncateUTF8(0): %q %v", s, tr)
	}
}

func TestProcessorConstructorAndNilGuards(t *testing.T) {
	if _, err := NewProcessor(nil, &fakeClient{}, nil, nil, nil); err == nil {
		t.Fatal("expected error for nil config")
	}
	if _, err := NewProcessor(newProcConfig(1, "auto"), nil, nil, nil, nil); err == nil {
		t.Fatal("expected error for nil client")
	}
	badCfg := newProcConfig(1, "auto")
	badCfg.Couchbase.BatchByteSizeLimit = "invalid"
	if _, err := NewProcessor(badCfg, &fakeClient{}, nil, nil, nil); err == nil {
		t.Fatal("expected validation error")
	}
	if _, err := NewProcessor(newProcConfig(1, "auto"), &fakeClient{}, nil, &testSinkHandler{initErr: errors.New("init fail")}, nil); err == nil {
		t.Fatal("expected OnInit error")
	}

	var nilProc *Processor
	nilProc.SetStopping(true)
	nilProc.MarkShuttingDown()
	nilProc.MarkExplicitClose()
	nilProc.SetForceCommit(true)
	nilProc.Cancel()
	nilProc.StartProcessor()
	nilProc.FlushPendingCommit()
	nilProc.Drain()
	nilProc.PrepareStartRebalancing()
	nilProc.PrepareEndRebalancing()
	nilProc.AddActions(nil, time.Now(), nil, true)
	nilProc.ProcessBatch(1, nil, nil, nil)
	nilProc.Close()
	if !nilProc.IsClosed() || nilProc.IsStopping() || nilProc.IsShuttingDown() || nilProc.DrainErr() != nil || nilProc.TakeFatalErr() != nil {
		t.Fatal("unexpected nil processor accessor return")
	}
}

func TestProcessorIntraBatchSameKeyOrderingSyncAndAsync(t *testing.T) {
	for _, async := range []bool{false, true} {
		name := "sync"
		if async {
			name = "async"
		}
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var activeHot atomic.Int32
			var overlap atomic.Bool
			var gotOrder []string

			fc := &fakeClient{
				execFn: func(_ context.Context, act *CBActionDocument, cb func(error)) {
					run := func() {
						if string(act.ID) == "hot" {
							if activeHot.Add(1) > 1 {
								overlap.Store(true)
							}
							if async {
								time.Sleep(200 * time.Microsecond)
							}
							mu.Lock()
							gotOrder = append(gotOrder, string(act.Source))
							mu.Unlock()
							activeHot.Add(-1)
						}
						cb(nil)
					}
					if async {
						go run()
						return
					}
					run()
				},
			}

			cfg := newProcConfig(1, "auto")
			cfg.Couchbase.BatchSizeLimit = 500
			cfg.Couchbase.MaxInflightRequests = 8
			proc, err := NewProcessor(cfg, fc, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer proc.Close()

			const n = 50
			acked := false
			committed := false
			proc.ProcessBatch(n, func(i int) (time.Time, []CBActionDocument) {
				return time.Now(), []CBActionDocument{
					NewSetAction([]byte("hot"), []byte(fmt.Sprintf("v%d", i))),
					NewSetAction([]byte(fmt.Sprintf("other-%d", i)), []byte("x")),
				}
			}, func() { acked = true }, func() { committed = true })

			if overlap.Load() {
				t.Fatal("same-key operations overlapped")
			}
			if len(gotOrder) != n {
				t.Fatalf("expected %d hot writes, got %d", n, len(gotOrder))
			}
			for i := range n {
				want := fmt.Sprintf("v%d", i)
				if gotOrder[i] != want {
					t.Fatalf("order mismatch at %d: got %q want %q", i, gotOrder[i], want)
				}
			}
			if !acked {
				t.Fatal("expected batch ack")
			}
			if committed {
				t.Fatal("auto mode must not call commitFn")
			}
			if proc.SnapshotMetrics().OpsInFlight != 0 {
				t.Fatalf("leaked opsInFlight: %d", proc.SnapshotMetrics().OpsInFlight)
			}
		})
	}
}

func TestProcessorPipelinedFIFOAndKeyConflictBarrier(t *testing.T) {
	b1Started := make(chan struct{})
	releaseB1 := make(chan struct{})
	var hotActive atomic.Int32
	var hotOverlap atomic.Bool
	var ackMu sync.Mutex
	var ackOrder []int
	var commits atomic.Int32

	fc := &fakeClient{
		execFn: func(_ context.Context, act *CBActionDocument, cb func(error)) {
			go func() {
				if string(act.ID) == "hot" {
					if hotActive.Add(1) > 1 {
						hotOverlap.Store(true)
					}
					if string(act.Source) == "first" {
						close(b1Started)
						<-releaseB1
					}
					hotActive.Add(-1)
				}
				cb(nil)
			}()
		},
	}

	cfg := newProcConfig(4, "manual")
	proc, err := NewProcessor(cfg, fc, func() { commits.Add(1) }, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer proc.Close()

	// Batch 1 holds key "hot".
	proc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
		return time.Now(), []CBActionDocument{NewSetAction([]byte("hot"), []byte("first"))}
	}, func() {
		ackMu.Lock()
		ackOrder = append(ackOrder, 1)
		ackMu.Unlock()
	}, nil)

	<-b1Started

	// Batch 2 has disjoint key — completes immediately but must wait in FIFO ack queue behind batch 1.
	proc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
		return time.Now(), []CBActionDocument{NewSetAction([]byte("disjoint"), []byte("v"))}
	}, func() {
		ackMu.Lock()
		ackOrder = append(ackOrder, 2)
		ackMu.Unlock()
	}, nil)

	// Batch 3 is skipped (0 actions) — also ordered strictly in FIFO queue.
	proc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
		return time.Now(), nil
	}, func() {
		ackMu.Lock()
		ackOrder = append(ackOrder, 3)
		ackMu.Unlock()
	}, nil)

	// Batch 4 conflicts on key "hot" — submit must block until batch 1 finishes.
	b4Done := make(chan struct{})
	go func() {
		defer close(b4Done)
		proc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
			return time.Now(), []CBActionDocument{NewSetAction([]byte("hot"), []byte("second"))}
		}, func() {
			ackMu.Lock()
			ackOrder = append(ackOrder, 4)
			ackMu.Unlock()
		}, nil)
	}()

	time.Sleep(30 * time.Millisecond)
	close(releaseB1)
	<-b4Done
	proc.Drain()
	proc.FlushPendingCommit()

	if hotOverlap.Load() {
		t.Fatal("cross-batch same-key writes overlapped")
	}
	ackMu.Lock()
	defer ackMu.Unlock()
	if fmt.Sprint(ackOrder) != "[1 2 3 4]" {
		t.Fatalf("expected FIFO ack order [1 2 3 4], got %v", ackOrder)
	}
	if commits.Load() == 0 {
		t.Fatal("expected manual checkpoint commit calls")
	}
	snap := proc.SnapshotMetrics()
	if snap.PipelineKeyConflictWaitTotal == 0 {
		t.Fatalf("expected key conflict wait > 0, got %d", snap.PipelineKeyConflictWaitTotal)
	}
}

func TestProcessorAutoModeDoesNotCommit(t *testing.T) {
	var commits atomic.Int32
	proc, err := NewProcessor(newProcConfig(2, "auto"), &fakeClient{}, func() { commits.Add(1) }, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	proc.ProcessBatch(2, func(i int) (time.Time, []CBActionDocument) {
		return time.Now(), []CBActionDocument{NewSetAction([]byte(fmt.Sprintf("k%d", i)), []byte("v"))}
	}, func() {}, func() { commits.Add(1) })
	proc.Drain()
	proc.FlushPendingCommit()
	proc.Close()
	if commits.Load() != 0 {
		t.Fatalf("auto mode must not invoke commit, got %d", commits.Load())
	}
}

func TestProcessorIgnoredErrorsAndSinkHandlerRetry(t *testing.T) {
	var attempts atomic.Int32
	fc := &fakeClient{
		execFn: func(_ context.Context, act *CBActionDocument, cb func(error)) {
			switch string(act.ID) {
			case "missing":
				cb(&gocbcore.KeyValueError{StatusCode: memd.StatusKeyNotFound})
			case "flaky":
				if attempts.Add(1) == 1 {
					cb(gocbcore.ErrTemporaryFailure)
					return
				}
				cb(nil)
			default:
				cb(nil)
			}
		},
	}

	var retriedErr error
	var opsDuringCallback int64 = -1
	var proc *Processor
	handler := &testSinkHandler{
		onError: func(sctx *SinkResponseHandlerContext) {
			opsDuringCallback = proc.SnapshotMetrics().OpsInFlight
			retriedErr = sctx.Retry(nil)
		},
	}

	cfg := newProcConfig(1, "manual")
	cfg.Couchbase.MaxInflightRequests = 2 // ensures Retry would deadlock if tokens weren't released before OnError!
	var err error
	proc, err = NewProcessor(cfg, fc, nil, handler, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer proc.Close()

	acked := false
	proc.ProcessBatch(3, func(i int) (time.Time, []CBActionDocument) {
		keys := []string{"missing", "flaky", "ok"}
		return time.Now(), []CBActionDocument{NewSetAction([]byte(keys[i]), []byte("v"))}
	}, func() { acked = true }, nil)

	if !acked || retriedErr != nil {
		t.Fatalf("acked=%v retriedErr=%v", acked, retriedErr)
	}
	if opsDuringCallback != 0 {
		t.Fatalf("expected all inflight tokens released before OnError, got opsInFlight=%d", opsDuringCallback)
	}
	if handler.okCalls.Load() != 2 || handler.errCalls.Load() != 1 {
		t.Fatalf("unexpected handler counts ok=%d err=%d", handler.okCalls.Load(), handler.errCalls.Load())
	}
	snap := proc.SnapshotMetrics()
	if snap.IgnoredKeyNotFoundTotal != 1 || snap.ErrorTempFailTotal != 1 {
		t.Fatalf("unexpected ignored/error metrics: %+v", snap)
	}
}

func TestProcessorFatalErrorSyncAndPipelined(t *testing.T) {
	failErr := errors.New("hard kv error")
	for _, conc := range []int{1, 2} {
		t.Run(fmt.Sprintf("conc=%d", conc), func(t *testing.T) {
			fc := &fakeClient{
				execFn: func(_ context.Context, _ *CBActionDocument, cb func(error)) {
					cb(failErr)
				},
			}
			proc, err := NewProcessor(newProcConfig(conc, "manual"), fc, nil, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer proc.Close()

			acked := false
			var panicked any
			func() {
				defer func() { panicked = recover() }()
				proc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
					return time.Now(), []CBActionDocument{NewSetAction([]byte("k"), []byte("v"))}
				}, func() { acked = true }, nil)
				proc.Drain()
			}()
			if acked {
				t.Fatal("failed batch must never be acked")
			}
			if panicked == nil {
				t.Fatal("expected fatal panic")
			}
		})
	}
}

func TestProcessorShutdownCancellationFiniteVsContinuous(t *testing.T) {
	fc := &fakeClient{
		execFn: func(ctx context.Context, _ *CBActionDocument, cb func(error)) {
			go func() {
				<-ctx.Done()
				cb(ctx.Err())
			}()
		},
	}

	// Continuous mode: Cancel() marks batch canceled without latching fatal panic.
	contCfg := newProcConfig(2, "auto")
	contProc, err := NewProcessor(contCfg, fc, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	contProc.MarkShuttingDown()
	contProc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
		return time.Now(), []CBActionDocument{NewSetAction([]byte("k"), []byte("v"))}
	}, func() { t.Error("canceled batch must not ack") }, nil)
	contProc.Cancel()
	if fatal := contProc.DrainErr(); fatal != nil {
		t.Fatalf("continuous shutdown cancel should not be fatal: %v", fatal)
	}
	contProc.Close()

	// Finite mode (implicit close): Cancel() latches fatal error so incomplete writes aren't swallowed.
	finCfg := newProcConfig(2, "auto")
	finCfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
	finProc, err := NewProcessor(finCfg, fc, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	finProc.MarkShuttingDown()
	finProc.ProcessBatch(1, func(int) (time.Time, []CBActionDocument) {
		return time.Now(), []CBActionDocument{NewSetAction([]byte("k"), []byte("v"))}
	}, func() { t.Error("canceled finite batch must not ack") }, nil)
	finProc.Cancel()
	if fatal := finProc.DrainErr(); fatal == nil {
		t.Fatal("expected fatal error on implicit finite shutdown cancel")
	}
	finProc.Close()
}

func TestProcessorLegacyAddActionsDefersAckAndTickerFlush(t *testing.T) {
	var writes atomic.Int32
	fc := &fakeClient{
		execFn: func(_ context.Context, _ *CBActionDocument, cb func(error)) {
			writes.Add(1)
			cb(nil)
		},
	}
	var commits atomic.Int32
	cfg := newProcConfig(1, "manual")
	cfg.Couchbase.BatchSizeLimit = 10
	cfg.Couchbase.BatchTickerDuration = 25 * time.Millisecond
	proc, err := NewProcessor(cfg, fc, func() { commits.Add(1) }, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var acked atomic.Bool
	proc.AddActions(&models.ListenerContext{Ack: func() { acked.Store(true) }}, time.Now(), []CBActionDocument{
		NewSetAction([]byte("k1"), []byte("v1")),
	}, true)
	if acked.Load() {
		t.Fatal("AddActions must NOT ack before KV write succeeds")
	}

	// Rebalance drops buffered un-acked actions without acking.
	proc.PrepareStartRebalancing()
	proc.AddActions(&models.ListenerContext{Ack: func() { t.Error("should drop during rebalance") }}, time.Now(), []CBActionDocument{
		NewSetAction([]byte("dropped"), []byte("v")),
	}, true)
	proc.PrepareEndRebalancing()

	var tickerAcked atomic.Bool
	proc.StartProcessor()
	proc.StartProcessor() // idempotent
	proc.AddActions(&models.ListenerContext{Ack: func() { tickerAcked.Store(true) }}, time.Now(), []CBActionDocument{
		NewSetAction([]byte("k2"), []byte("v2")),
	}, true)

	deadline := time.Now().Add(time.Second)
	for !tickerAcked.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !tickerAcked.Load() || writes.Load() != 1 || commits.Load() == 0 {
		t.Fatalf("tickerAcked=%v writes=%d commits=%d", tickerAcked.Load(), writes.Load(), commits.Load())
	}

	// Unflushed action flushes on Close().
	var closeAcked atomic.Bool
	proc.AddActions(&models.ListenerContext{Ack: func() { closeAcked.Store(true) }}, time.Now(), []CBActionDocument{
		NewSetAction([]byte("k3"), []byte("v3")),
	}, true)
	proc.Close()
	if !closeAcked.Load() || writes.Load() != 2 {
		t.Fatalf("closeAcked=%v writes=%d", closeAcked.Load(), writes.Load())
	}
}

func TestProcessorChunkSplittingAndForceCommit(t *testing.T) {
	fc := &fakeClient{}
	cfg := newProcConfig(2, "auto")
	cfg.Couchbase.BatchSizeLimit = 2
	cfg.Couchbase.BatchByteSizeLimit = 10
	proc, err := NewProcessor(cfg, fc, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer proc.Close()

	proc.SetForceCommit(true)
	acked := false
	proc.ProcessBatch(5, func(i int) (time.Time, []CBActionDocument) {
		return time.Now(), []CBActionDocument{
			NewSetAction([]byte(fmt.Sprintf("k%d", i)), []byte("123456")),
		}
	}, func() { acked = true }, nil)
	if !acked || fc.execCalls.Load() != 5 {
		t.Fatalf("acked=%v execCalls=%d", acked, fc.execCalls.Load())
	}
}
