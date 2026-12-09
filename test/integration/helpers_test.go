package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dcpcouchbase "github.com/Trendyol/go-dcp-couchbase"
	"github.com/Trendyol/go-dcp-couchbase/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/couchbase/gocbcore/v10"
)

type testEnv struct {
	cbHost string
	cbUser string
	cbPass string
}

var nameSeq atomic.Uint64

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), nameSeq.Add(1))
}

func loadTestEnv() testEnv {
	envOr := func(k, def string) string {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
		return def
	}
	return testEnv{
		cbHost: envOr("CB_HOST", "localhost:8091"),
		cbUser: envOr("CB_USERNAME", "user"),
		cbPass: envOr("CB_PASSWORD", "password"),
	}
}

func pickFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pickFreePort: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func waitForStack(t *testing.T, env testEnv) {
	t.Helper()
	hc := &http.Client{Timeout: 5 * time.Second}
	for _, bucket := range []string{"dcp-test", "dcp-test-backup", "live-test", "live-target", "checkpoint-bucket-name"} {
		waitFor(t, 2*time.Minute, "couchbase bucket "+bucket+" ready", func() bool {
			req, err := http.NewRequestWithContext(
				context.Background(),
				http.MethodGet,
				fmt.Sprintf("http://%s/pools/default/buckets/%s", env.cbHost, url.PathEscape(bucket)),
				nil,
			)
			if err != nil {
				return false
			}
			req.SetBasicAuth(env.cbUser, env.cbPass)
			resp, err := hc.Do(req)
			if err != nil {
				return false
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"status":"healthy"`)
		})
	}
}

func cbBucketItemCount(env testEnv, bucket string) (int64, error) {
	hc := &http.Client{Timeout: 5 * time.Second}
	statsURL := fmt.Sprintf("http://%s/pools/default/buckets/%s", env.cbHost, url.PathEscape(bucket))
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, statsURL, nil)
	if err != nil {
		return 0, err
	}
	req.SetBasicAuth(env.cbUser, env.cbPass)
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("status %d", resp.StatusCode)
	}
	var info struct {
		BasicStats struct {
			ItemCount int64 `json:"itemCount"`
		} `json:"basicStats"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		return 0, err
	}
	return info.BasicStats.ItemCount, nil
}

func cbFlushBucket(t *testing.T, env testEnv, bucket string) {
	t.Helper()
	flushURL := fmt.Sprintf("http://%s/pools/default/buckets/%s/controller/doFlush", env.cbHost, url.PathEscape(bucket))
	hc := &http.Client{Timeout: 30 * time.Second}
	waitFor(t, 45*time.Second, "flush bucket "+bucket, func() bool {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, flushURL, nil)
		if err != nil {
			return false
		}
		req.SetBasicAuth(env.cbUser, env.cbPass)
		resp, err := hc.Do(req)
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	waitFor(t, 30*time.Second, "bucket "+bucket+" empty", func() bool {
		n, err := cbBucketItemCount(env, bucket)
		return err == nil && n == 0
	})
}

func scrapeMetrics(port int) (string, error) {
	hc := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(
		context.Background(),
		http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/metrics", port),
		nil,
	)
	if err != nil {
		return "", err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metrics status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	return string(body), nil
}

type cbAgent struct {
	agent *gocbcore.Agent
}

func newCBAgent(t *testing.T, env testEnv, bucket string) *cbAgent {
	t.Helper()
	agent, err := gocbcore.CreateAgent(&gocbcore.AgentConfig{
		UserAgent:  "go-dcp-couchbase-integration",
		BucketName: bucket,
		SeedConfig: gocbcore.SeedConfig{
			HTTPAddrs: []string{env.cbHost},
		},
		SecurityConfig: gocbcore.SecurityConfig{
			Auth: gocbcore.PasswordAuthProvider{Username: env.cbUser, Password: env.cbPass},
		},
		IoConfig: gocbcore.IoConfig{UseCollections: true},
	})
	if err != nil {
		t.Fatalf("CreateAgent(%s): %v", bucket, err)
	}
	t.Cleanup(func() { _ = agent.Close() })

	readyCh := make(chan error, 1)
	if _, err := agent.WaitUntilReady(
		time.Now().Add(30*time.Second),
		gocbcore.WaitUntilReadyOptions{},
		func(_ *gocbcore.WaitUntilReadyResult, e error) { readyCh <- e },
	); err != nil {
		t.Fatalf("WaitUntilReady(%s): %v", bucket, err)
	}
	if err := <-readyCh; err != nil {
		t.Fatalf("WaitUntilReady(%s) cb: %v", bucket, err)
	}
	return &cbAgent{agent: agent}
}

func (c *cbAgent) upsert(t *testing.T, scope, col, key string, value []byte, expiry uint32) {
	t.Helper()
	errCh := make(chan error, 1)
	if _, err := c.agent.Set(gocbcore.SetOptions{
		Key:            []byte(key),
		Value:          value,
		Expiry:         expiry,
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.StoreResult, e error) { errCh <- e }); err != nil {
		t.Fatalf("Set(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Set(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) remove(t *testing.T, scope, col, key string) {
	t.Helper()
	errCh := make(chan error, 1)
	if _, err := c.agent.Delete(gocbcore.DeleteOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(10 * time.Second),
	}, func(_ *gocbcore.DeleteResult, e error) { errCh <- e }); err != nil {
		t.Fatalf("Delete(%s): %v", key, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Delete(%s) cb: %v", key, err)
	}
}

func (c *cbAgent) get(scope, col, key string) ([]byte, uint32, bool, error) {
	type res struct {
		val   []byte
		flags uint32
		err   error
	}
	ch := make(chan res, 1)
	if _, err := c.agent.Get(gocbcore.GetOptions{
		Key:            []byte(key),
		ScopeName:      scope,
		CollectionName: col,
		Deadline:       time.Now().Add(5 * time.Second),
	}, func(r *gocbcore.GetResult, e error) {
		if e != nil || r == nil {
			ch <- res{err: e}
			return
		}
		ch <- res{val: r.Value, flags: r.Flags}
	}); err != nil {
		return nil, 0, false, err
	}
	out := <-ch
	if errors.Is(out.err, gocbcore.ErrDocumentNotFound) {
		return nil, 0, false, nil
	}
	if out.err != nil {
		return nil, 0, false, out.err
	}
	return out.val, out.flags, true, nil
}

func (c *cbAgent) touchLazyExpiry(scope, col, key string) {
	_, _, _, _ = c.get(scope, col, key)
}

func baseLiveConfig(env testEnv, srcBucket, dstBucket, groupName string, port int) *config.Config {
	return &config.Config{
		Couchbase: config.Couchbase{
			Hosts:               []string{env.cbHost},
			Username:            env.cbUser,
			Password:            env.cbPass,
			BucketName:          dstBucket,
			ScopeName:           "_default",
			CollectionName:      "_default",
			BatchSizeLimit:      256,
			BatchTickerDuration: 100 * time.Millisecond,
			ConcurrentRequest:   2,
			RequestTimeout:      15 * time.Second,
		},
		Dcp: dcpConfig.Dcp{
			Hosts:              []string{env.cbHost},
			Username:           env.cbUser,
			Password:           env.cbPass,
			BucketName:         srcBucket,
			RollbackMitigation: dcpConfig.RollbackMitigation{Disabled: true},
			API:                dcpConfig.API{Port: port},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: groupName,
					Membership: dcpConfig.DCPGroupMembership{
						Type:           "static",
						MemberNumber:   1,
						TotalMembers:   1,
						RebalanceDelay: 500 * time.Millisecond,
					},
				},
			},
			Metadata: dcpConfig.Metadata{
				Type:     dcpConfig.MetadataTypeCouchbase,
				ReadOnly: true,
				Config: map[string]string{
					"bucket":     "checkpoint-bucket-name",
					"scope":      "_default",
					"collection": "_default",
				},
			},
		},
	}
}

func startConnectorAsync(t *testing.T, c dcpcouchbase.Connector) func() {
	t.Helper()
	done := make(chan struct{})
	panicCh := make(chan any, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				panicCh <- r
			}
			close(done)
		}()
		c.Start()
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			c.Close()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Errorf("connector.Start did not exit within 30s after Close")
			}
			select {
			case r := <-panicCh:
				t.Errorf("connector.Start panicked: %v", r)
			default:
			}
		})
	}
	t.Cleanup(stop)
	return stop
}
