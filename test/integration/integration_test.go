package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dcpcouchbase "github.com/Trendyol/go-dcp-couchbase"
	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

const expectedTravelSampleDocs = 31591

func TestTravelSampleIngestionAndMetrics(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "dcp-test-backup")

	// Exercise the checked-in config.yml path directly (default auto checkpoint + high priority).
	conn, err := dcpcouchbase.NewConnectorBuilder("config.yml").
		SetMapper(dcpcouchbase.DefaultMapper).
		Build()
	if err != nil {
		t.Fatalf("Build(config.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	waitFor(t, 3*time.Minute, "31591 travel-sample documents replicated", func() bool {
		n, err := cbBucketItemCount(env, "dcp-test-backup")
		return err == nil && n == expectedTravelSampleDocs
	})

	dst := newCBAgent(t, env, "dcp-test-backup")
	val, _, ok, err := dst.get("_default", "_default", "airline_10")
	if err != nil || !ok || !strings.Contains(string(val), "40-Mile Air") {
		t.Fatalf("unexpected sample doc airline_10: ok=%v err=%v val=%q", ok, err, string(val))
	}

	// Default go-dcp API port is 8080 when not overridden in config.yml.
	metricsBody, err := scrapeMetrics(8080)
	if err != nil {
		t.Fatalf("scrapeMetrics(8080): %v", err)
	}
	expectedFamilies := []string{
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
	for _, fam := range expectedFamilies {
		if !strings.Contains(metricsBody, fam) {
			t.Errorf("missing expected metric family %q on /metrics", fam)
		}
	}
	for _, forbidden := range []string{
		"cbgo_couchbase_connector_dcp_event_total",
		"cbgo_couchbase_connector_checkpoint_commit_total",
		"cbgo_couchbase_connector_checkpoint_commit_duration_seconds",
	} {
		if strings.Contains(metricsBody, forbidden) {
			t.Errorf("unexpected duplicate go-dcp metric %q on /metrics", forbidden)
		}
	}

	stop()
}

func TestLiveMutationsHotKeyOrderingDeleteExpireAndMultiCollection(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "live-target")

	cfg := baseLiveConfig(env, "live-test", "live-target", uniqueName("grp-live"), pickFreePort(t))
	cfg.Couchbase.ConcurrentRequest = 4
	cfg.Couchbase.BatchSizeLimit = 16
	cfg.Couchbase.CollectionMapping = map[string]string{
		"shop.orders": "shop.orders",
	}
	cfg.Dcp.Scopes = []dcpConfig.ScopeFilter{
		{Name: "_default", Collections: []string{"_default"}},
		{Name: "shop", Collections: []string{"orders"}},
	}

	conn, err := dcpcouchbase.NewConnectorBuilder(cfg).
		SetMapper(func(ctx couchbase.EventContext) []couchbase.CBActionDocument {
			key := string(ctx.Key)
			if strings.HasPrefix(key, "audit::") && ctx.IsMutated {
				act := couchbase.NewSetAction(ctx.Key, ctx.Value)
				act.SetScopeName("audit").SetCollectionName("events")
				return []couchbase.CBActionDocument{act}
			}
			return dcpcouchbase.DefaultMapper(ctx)
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	stop := startConnectorAsync(t, conn)

	src := newCBAgent(t, env, "live-test")
	dst := newCBAgent(t, env, "live-target")

	// Multi-collection mutation (shop.orders -> live-target/shop.orders) + per-action override (audit::1 -> audit.events).
	src.upsert(t, "shop", "orders", "ord-1", []byte(`{"status":"created"}`), 0)
	src.upsert(t, "_default", "_default", "audit::1", []byte(`{"actor":"sys"}`), 0)
	src.upsert(t, "_default", "_default", "to-delete", []byte(`{"tmp":1}`), 0)
	src.upsert(t, "_default", "_default", "to-expire", []byte(`{"ttl":true}`), 2)

	// Hot-key sequential updates across concurrent batches: final target value MUST be v49.
	for i := range 50 {
		src.upsert(t, "_default", "_default", "hot-key-1", []byte(fmt.Sprintf(`{"v":%d}`, i)), 0)
	}

	waitFor(t, 45*time.Second, "live docs replicated across collections", func() bool {
		vOrd, _, okOrd, _ := dst.get("shop", "orders", "ord-1")
		vAud, _, okAud, _ := dst.get("audit", "events", "audit::1")
		vHot, _, okHot, _ := dst.get("_default", "_default", "hot-key-1")
		_, _, okDel, _ := dst.get("_default", "_default", "to-delete")
		return okOrd && string(vOrd) == `{"status":"created"}` &&
			okAud && string(vAud) == `{"actor":"sys"}` &&
			okHot && string(vHot) == `{"v":49}` &&
			okDel
	})

	// Verify CollectionTargetClient.GetFrom reads across collections.
	ctc, ok := conn.GetTargetClient().(couchbase.CollectionTargetClient)
	if !ok {
		t.Fatal("expected GetTargetClient to implement CollectionTargetClient")
	}
	getCh := make(chan string, 1)
	if err := ctc.GetFrom(context.Background(), "shop", "orders", []byte("ord-1"), func(r *couchbase.GetResult, e error) {
		if e != nil || r == nil {
			getCh <- "ERR:" + fmt.Sprint(e)
			return
		}
		getCh <- string(r.Value)
	}); err != nil {
		t.Fatalf("GetFrom: %v", err)
	}
	if got := <-getCh; got != `{"status":"created"}` {
		t.Fatalf("CollectionTargetClient.GetFrom mismatch: %q", got)
	}

	// Explicit deletion propagates to target.
	src.remove(t, "_default", "_default", "to-delete")
	waitFor(t, 30*time.Second, "deleted doc removed from target", func() bool {
		_, _, exists, err := dst.get("_default", "_default", "to-delete")
		return err == nil && !exists
	})

	// TTL expiration propagates to target (trigger lazy expiration via Get after TTL elapses).
	time.Sleep(3 * time.Second)
	waitFor(t, 30*time.Second, "expired doc removed from target", func() bool {
		src.touchLazyExpiry("_default", "_default", "to-expire")
		_, _, exists, err := dst.get("_default", "_default", "to-expire")
		return err == nil && !exists
	})

	stop()
}

func TestBatchMapperSubdocCustomFlagsAndYAMLEnvExpansion(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "live-target")

	t.Setenv("CB_INT_PASSWORD", env.cbPass)
	t.Setenv("CB_INT_BATCH", "64")
	port := pickFreePort(t)
	cfgPath := filepath.Join(t.TempDir(), "env-config.yml")
	yamlBody := fmt.Sprintf(`
hosts:
  - %s
username: %s
password: ${CB_INT_PASSWORD}
bucketName: live-test
rollbackMitigation:
  disabled: true
api:
  port: %d
dcp:
  group:
    name: %s
metadata:
  type: couchbase
  readOnly: true
  config:
    bucket: checkpoint-bucket-name
    scope: _default
    collection: _default
couchbase:
  hosts:
    - %s
  username: %s
  password: ${CB_INT_PASSWORD}
  bucketName: live-target
  batchSizeLimit: ${CB_INT_BATCH}
  batchTickerDuration: 100ms
`, env.cbHost, env.cbUser, port, uniqueName("grp-yaml"), env.cbHost, env.cbUser)
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatal(err)
	}

	customFlags := gocbcore.EncodeCommonFlags(gocbcore.BinaryType, gocbcore.NoCompression)
	conn, err := dcpcouchbase.NewConnectorBuilder(cfgPath).
		SetBatchMapper(func(batch *models.Batch) [][]couchbase.CBActionDocument {
			out := make([][]couchbase.CBActionDocument, len(batch.Items))
			for i := range batch.Items {
				item := &batch.Items[i]
				if item.Kind != models.BatchEventMutation {
					continue
				}
				if string(item.Key) == "seed-ops" {
					binDoc := couchbase.NewSetAction([]byte("bin-doc"), []byte("raw-bytes"))
					binDoc.SetDocumentFlags(customFlags)

					subDoc := couchbase.NewMutateInAction([]byte("sub-doc"), []byte("a"), []byte(`1`))
					multi := couchbase.NewMultiMutateInAction([]byte("sub-doc"), []couchbase.PathValue{
						{Path: []byte("b"), Value: []byte(`"two"`)},
						{Path: []byte("dropMe"), Value: []byte(`true`)},
						{Path: []byte("items"), Value: []byte(`[]`)},
					})
					multiOps := couchbase.NewMultiMutateInActionWithOps([]byte("sub-doc"), []gocbcore.SubDocOp{
						{Op: memd.SubDocOpDictSet, Path: "c", Value: []byte(`3`)},
					})
					arrApp := couchbase.NewArrayAppendAction([]byte("sub-doc"), []byte("items"), []byte(`"x"`))
					delPath := couchbase.NewDeletePathAction([]byte("sub-doc"), []byte("dropMe"))
					inc1 := couchbase.NewIncrementAction([]byte("counter-doc"), 10, 5)
					inc2 := couchbase.NewIncrementAction([]byte("counter-doc"), 10, 7)

					out[i] = []couchbase.CBActionDocument{binDoc, subDoc, multi, multiOps, arrApp, delPath, inc1, inc2}
				}
			}
			return out
		}).
		Build()
	if err != nil {
		t.Fatalf("Build(env-config.yml): %v", err)
	}
	stop := startConnectorAsync(t, conn)

	src := newCBAgent(t, env, "live-test")
	dst := newCBAgent(t, env, "live-target")
	src.upsert(t, "_default", "_default", "seed-ops", []byte(`{"go":true}`), 0)

	waitFor(t, 30*time.Second, "subdoc, custom flags, and counter actions applied", func() bool {
		binVal, flags, okBin, _ := dst.get("_default", "_default", "bin-doc")
		subVal, _, okSub, _ := dst.get("_default", "_default", "sub-doc")
		cntVal, _, okCnt, _ := dst.get("_default", "_default", "counter-doc")
		if !okBin || !okSub || !okCnt {
			return false
		}
		if string(binVal) != "raw-bytes" || flags != customFlags {
			return false
		}
		if string(cntVal) != "17" {
			return false
		}
		var doc map[string]any
		if err := json.Unmarshal(subVal, &doc); err != nil {
			return false
		}
		_, hasDrop := doc["dropMe"]
		return doc["a"] == float64(1) && doc["b"] == "two" && doc["c"] == float64(3) && !hasDrop
	})

	stop()
}

func TestRejectionLogSinkResponseHandlerSameBucket(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "live-target")

	// Pre-create target doc so a MutateIn with mismatched non-zero CAS fails deterministically.
	dst := newCBAgent(t, env, "live-target")
	dst.upsert(t, "_default", "_default", "cas-victim", []byte(`{"orig":true}`), 0)

	port := pickFreePort(t)
	cfg := baseLiveConfig(env, "live-test", "live-target", uniqueName("grp-rej"), port)
	cfg.Couchbase.RejectionLog.ScopeName = "_default"
	cfg.Couchbase.RejectionLog.CollectionName = "rejects"
	cfg.Couchbase.RejectionLog.KeyPrefix = "dlq::"
	cfg.Couchbase.RejectionLog.IncludeSource = true

	conn, err := dcpcouchbase.NewConnectorBuilder(cfg).
		SetSinkResponseHandler(couchbase.NewRejectionLogSinkResponseHandler()).
		SetMapper(func(ctx couchbase.EventContext) []couchbase.CBActionDocument {
			if !ctx.IsMutated {
				return nil
			}
			act := couchbase.NewMutateInAction(ctx.Key, []byte("x"), []byte(`123`))
			act.SetCas(999999)
			return []couchbase.CBActionDocument{act}
		}).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	stop := startConnectorAsync(t, conn)

	src := newCBAgent(t, env, "live-test")
	src.upsert(t, "_default", "_default", "cas-victim", []byte(`{"update":1}`), 0)

	waitFor(t, 30*time.Second, "dead-letter doc written to _default.rejects", func() bool {
		val, _, ok, _ := dst.get("_default", "rejects", "dlq::cas-victim")
		if !ok {
			return false
		}
		var rec map[string]any
		if err := json.Unmarshal(val, &rec); err != nil {
			return false
		}
		return rec["id"] == "cas-victim" && rec["actionType"] == "MutateIn" && rec["source"] == "123"
	})

	waitFor(t, 10*time.Second, "rejection_log_total success=1 in metrics", func() bool {
		metricsBody, err := scrapeMetrics(port)
		if err != nil {
			return false
		}
		for line := range strings.SplitSeq(metricsBody, "\n") {
			if strings.HasPrefix(line, "cbgo_couchbase_connector_rejection_log_total{") &&
				strings.Contains(line, `result="success"`) &&
				strings.HasSuffix(line, "} 1") {
				return true
			}
		}
		return false
	})

	stop()
}

func TestFiniteModeAndCheckpointResumeAutoAndManual(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)

	for _, cpType := range []string{"auto", "manual"} {
		t.Run("checkpoint="+cpType, func(t *testing.T) {
			cbFlushBucket(t, env, "live-test")
			cbFlushBucket(t, env, "live-target")
			cbFlushBucket(t, env, "checkpoint-bucket-name")

			src := newCBAgent(t, env, "live-test")
			dst := newCBAgent(t, env, "live-target")
			for i := range 20 {
				src.upsert(t, "_default", "_default", fmt.Sprintf("p1-%02d", i), []byte(`{"p":1}`), 0)
			}

			groupName := uniqueName("grp-fin-" + cpType)
			runFinite := func() int64 {
				var seen atomic.Int64
				cfg := baseLiveConfig(env, "live-test", "live-target", groupName, pickFreePort(t))
				cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
				cfg.Dcp.Metadata.ReadOnly = false
				cfg.Dcp.Checkpoint.Type = cpType
				c, err := dcpcouchbase.NewConnectorBuilder(cfg).
					SetMapper(func(ctx couchbase.EventContext) []couchbase.CBActionDocument {
						if ctx.IsMutated {
							seen.Add(1)
						}
						return dcpcouchbase.DefaultMapper(ctx)
					}).
					Build()
				if err != nil {
					t.Fatal(err)
				}
				c.Start()
				return seen.Load()
			}

			firstSeen := runFinite()
			if firstSeen != 20 {
				t.Fatalf("phase 1 (%s): expected 20 docs, got %d", cpType, firstSeen)
			}
			waitFor(t, 15*time.Second, "20 phase-1 docs in target", func() bool {
				n, err := cbBucketItemCount(env, "live-target")
				return err == nil && n == 20
			})

			for i := range 15 {
				src.upsert(t, "_default", "_default", fmt.Sprintf("p2-%02d", i), []byte(`{"p":2}`), 0)
			}
			secondSeen := runFinite()
			if secondSeen != 15 {
				t.Fatalf("phase 2 (%s): expected 15 resumed docs without replay, got %d", cpType, secondSeen)
			}
			v, _, ok, err := dst.get("_default", "_default", "p2-14")
			if err != nil || !ok || string(v) != `{"p":2}` {
				t.Fatalf("missing resumed doc p2-14: ok=%v err=%v val=%q", ok, err, string(v))
			}
		})
	}
}

func TestTwoPodCouchbaseMembershipRebalance(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "live-target")
	cbFlushBucket(t, env, "checkpoint-bucket-name")

	groupName := uniqueName("grp-rebal")
	mkPod := func() dcpcouchbase.Connector {
		cfg := baseLiveConfig(env, "live-test", "live-target", groupName, pickFreePort(t))
		cfg.Dcp.Metadata.ReadOnly = false
		cfg.Dcp.Dcp.Group.Membership = dcpConfig.DCPGroupMembership{
			Type:           "couchbase",
			RebalanceDelay: 500 * time.Millisecond,
		}
		c, err := dcpcouchbase.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	stop1 := startConnectorAsync(t, mkPod())
	stop2 := startConnectorAsync(t, mkPod())

	src := newCBAgent(t, env, "live-test")
	for i := range 60 {
		src.upsert(t, "_default", "_default", fmt.Sprintf("reb-%03d", i), []byte(`{"w":1}`), 0)
	}
	waitFor(t, 60*time.Second, "60 docs across 2 pods", func() bool {
		n, err := cbBucketItemCount(env, "live-target")
		return err == nil && n == 60
	})

	stop2()
	for i := 60; i < 100; i++ {
		src.upsert(t, "_default", "_default", fmt.Sprintf("reb-%03d", i), []byte(`{"w":2}`), 0)
	}
	waitFor(t, 60*time.Second, "100 docs after pod-2 leaves", func() bool {
		n, err := cbBucketItemCount(env, "live-target")
		return err == nil && n == 100
	})

	stop1()
}

type stalledClient struct {
	started chan struct{}
	once    atomic.Bool
}

func (s *stalledClient) Connect() error            { return nil }
func (s *stalledClient) GetAgent() *gocbcore.Agent { return nil }
func (s *stalledClient) CreatePath(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (s *stalledClient) CreateDocument(context.Context, string, string, []byte, []byte, uint32, uint32, gocbcore.StoreCallback) error {
	return nil
}

func (s *stalledClient) DeleteDocument(context.Context, string, string, []byte, *gocbcore.Cas, gocbcore.DeleteCallback) error {
	return nil
}

func (s *stalledClient) DeletePath(context.Context, string, string, []byte, []byte, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (s *stalledClient) ArrayAppend(context.Context, string, string, []byte, []byte, []byte, memd.SubdocDocFlag, *gocbcore.Cas, uint32, bool, gocbcore.MutateInCallback) error {
	return nil
}

func (s *stalledClient) Increment(context.Context, string, string, []byte, uint64, uint64, *gocbcore.Cas, uint32, bool, gocbcore.CounterCallback) error {
	return nil
}

func (s *stalledClient) Execute(ctx context.Context, _ *couchbase.CBActionDocument, cb func(error)) {
	if s.once.CompareAndSwap(false, true) {
		close(s.started)
	}
	go func() {
		<-ctx.Done()
		cb(ctx.Err())
	}()
}
func (s *stalledClient) Close() {}

func TestBoundedShutdownWhenTargetStalls(t *testing.T) {
	env := loadTestEnv()
	waitForStack(t, env)
	cbFlushBucket(t, env, "live-test")

	src := newCBAgent(t, env, "live-test")
	src.upsert(t, "_default", "_default", "stall-1", []byte(`{"stall":true}`), 0)

	sc := &stalledClient{started: make(chan struct{})}
	cfg := baseLiveConfig(env, "live-test", "live-target", uniqueName("grp-stall"), pickFreePort(t))
	cfg.Couchbase.RequestTimeout = 2 * time.Minute

	conn, err := dcpcouchbase.NewConnectorBuilder(cfg).
		SetClient(sc).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	stop := startConnectorAsync(t, conn)

	select {
	case <-sc.started:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for stalled Execute call")
	}

	t0 := time.Now()
	stop()
	elapsed := time.Since(t0)
	if elapsed > 25*time.Second {
		t.Fatalf("expected bounded ~15s shutdown despite 2m requestTimeout, took %v", elapsed)
	}
}
