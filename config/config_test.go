package config

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
)

func validTestConfig() *Config {
	cfg := &Config{
		Couchbase: Couchbase{
			Hosts:      []string{"localhost:8091"},
			Username:   "user",
			Password:   "super-secret-pass",
			BucketName: "target-bucket",
		},
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{"couchbase://srcuser:srcsecret@127.0.0.1:8091"},
			Username:   "srcuser",
			Password:   "src-secret-pass",
			BucketName: "source-bucket",
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func TestApplyDefaultsAndPreserveCallerSettings(t *testing.T) {
	var nilCfg *Config
	nilCfg.ApplyDefaults() // must not panic

	cfg := &Config{
		Couchbase: Couchbase{
			Hosts:      []string{"localhost:8091"},
			BucketName: "target",
		},
	}
	cfg.ApplyDefaults()

	if cfg.Couchbase.ScopeName != DefaultScopeName {
		t.Fatalf("expected default scope %q, got %q", DefaultScopeName, cfg.Couchbase.ScopeName)
	}
	if cfg.Couchbase.CollectionName != DefaultCollectionName {
		t.Fatalf("expected default collection %q, got %q", DefaultCollectionName, cfg.Couchbase.CollectionName)
	}
	if cfg.Couchbase.ConnectionTimeout != time.Minute {
		t.Fatalf("expected 1m connectionTimeout, got %v", cfg.Couchbase.ConnectionTimeout)
	}
	if cfg.Couchbase.ConnectionBufferSize != 20*1024*1024 {
		t.Fatalf("expected 20 MiB connectionBufferSize, got %d", cfg.Couchbase.ConnectionBufferSize)
	}
	if cfg.Couchbase.WritePoolSizePerNode != 2 {
		t.Fatalf("expected writePoolSizePerNode=2, got %d", cfg.Couchbase.WritePoolSizePerNode)
	}
	if cfg.Couchbase.BatchTickerDuration != time.Second {
		t.Fatalf("expected 1s batchTickerDuration, got %v", cfg.Couchbase.BatchTickerDuration)
	}
	if cfg.Couchbase.BatchSizeLimit != 2048 {
		t.Fatalf("expected batchSizeLimit=2048, got %d", cfg.Couchbase.BatchSizeLimit)
	}
	if cfg.Couchbase.ConcurrentRequest != 4 {
		t.Fatalf("expected concurrentRequest=4, got %d", cfg.Couchbase.ConcurrentRequest)
	}
	if cfg.Couchbase.MaxInflightRequests != 4096 {
		t.Fatalf("expected maxInflightRequests=4096, got %d", cfg.Couchbase.MaxInflightRequests)
	}
	if cfg.Couchbase.BatchByteSizeLimit != "10mb" {
		t.Fatalf("expected batchByteSizeLimit=10mb, got %v", cfg.Couchbase.BatchByteSizeLimit)
	}
	if cfg.Couchbase.RequestTimeout != time.Minute {
		t.Fatalf("expected 1m requestTimeout, got %v", cfg.Couchbase.RequestTimeout)
	}
	if cfg.Couchbase.RejectionLog.ScopeName != DefaultScopeName ||
		cfg.Couchbase.RejectionLog.CollectionName != DefaultCollectionName ||
		cfg.Couchbase.RejectionLog.KeyPrefix != "reject::" {
		t.Fatalf("unexpected rejectionLog defaults: %+v", cfg.Couchbase.RejectionLog)
	}
	if cfg.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityHigh {
		t.Fatalf("expected default priority %q, got %q", dcpConfig.DcpPriorityHigh, cfg.Dcp.Dcp.Config.Priority)
	}
	if cfg.Dcp.Checkpoint.Type != "auto" {
		t.Fatalf("expected default checkpoint.type auto, got %q", cfg.Dcp.Checkpoint.Type)
	}
	if cfg.Dcp.Checkpoint.Interval != 0 {
		t.Fatalf("expected checkpoint.interval untouched (0 -> go-dcp 60s default), got %v", cfg.Dcp.Checkpoint.Interval)
	}

	// Verify caller-supplied values (including ConnectionTimeout and ConnectionBufferSize) are preserved.
	custom := &Config{
		Couchbase: Couchbase{
			Hosts:                []string{"localhost:8091"},
			BucketName:           "target",
			ScopeName:            "shop",
			CollectionName:       "orders",
			ConnectionTimeout:    12 * time.Second,
			ConnectionBufferSize: 4 * 1024 * 1024,
			WritePoolSizePerNode: 5,
			BatchTickerDuration:  250 * time.Millisecond,
			BatchSizeLimit:       3000,
			ConcurrentRequest:    8,
			BatchByteSizeLimit:   "32mb",
			RequestTimeout:       15 * time.Second,
			RejectionLog: RejectionLog{
				ScopeName:      "dlq",
				CollectionName: "failed",
				KeyPrefix:      "err::",
			},
		},
	}
	custom.Dcp.Dcp.Config.Priority = "low"
	custom.Dcp.Checkpoint.Type = "  MANUAL "
	custom.ApplyDefaults()

	if custom.Couchbase.ConnectionTimeout != 12*time.Second {
		t.Fatalf("connectionTimeout overwritten: %v", custom.Couchbase.ConnectionTimeout)
	}
	if custom.Couchbase.ConnectionBufferSize != 4*1024*1024 {
		t.Fatalf("connectionBufferSize overwritten: %d", custom.Couchbase.ConnectionBufferSize)
	}
	if custom.Couchbase.MaxInflightRequests != 6000 {
		t.Fatalf("expected maxInflightRequests=batchSizeLimit*2 (6000), got %d", custom.Couchbase.MaxInflightRequests)
	}
	if custom.Dcp.Dcp.Config.Priority != "low" {
		t.Fatalf("explicit priority overwritten: %q", custom.Dcp.Dcp.Config.Priority)
	}
	if custom.Dcp.Checkpoint.Type != "manual" {
		t.Fatalf("expected normalized checkpoint.type manual, got %q", custom.Dcp.Checkpoint.Type)
	}
}

func TestCloneDeepCopies(t *testing.T) {
	var nilCfg *Config
	if nilCfg.Clone() != nil {
		t.Fatal("expected nil Clone for nil Config")
	}

	orig := validTestConfig()
	orig.Couchbase.CollectionMapping = map[string]string{"orders": "shop.orders"}
	cp := orig.Clone()

	cp.Couchbase.Hosts[0] = "other:8091"
	cp.Couchbase.CollectionMapping["orders"] = "audit.orders"
	cp.Dcp.Hosts[0] = "other-src:8091"

	if orig.Couchbase.Hosts[0] != "localhost:8091" {
		t.Fatalf("original hosts mutated: %v", orig.Couchbase.Hosts)
	}
	if orig.Couchbase.CollectionMapping["orders"] != "shop.orders" {
		t.Fatalf("original collectionMapping mutated: %v", orig.Couchbase.CollectionMapping)
	}
	if orig.Dcp.Hosts[0] == "other-src:8091" {
		t.Fatalf("original dcp hosts mutated: %v", orig.Dcp.Hosts)
	}
}

func TestNormalizeCheckpointType(t *testing.T) {
	cases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"", "auto", false},
		{"   ", "auto", false},
		{"auto", "auto", false},
		{" AUTO ", "auto", false},
		{"manual", "manual", false},
		{"Manual", "manual", false},
		{"periodic", "", true},
		{"off", "", true},
	}
	for _, tc := range cases {
		got, err := NormalizeCheckpointType(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("NormalizeCheckpointType(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeCheckpointType(%q)=%q want %q", tc.in, got, tc.want)
		}
	}
}

func TestValidate(t *testing.T) {
	var nilCfg *Config
	if err := nilCfg.Validate(); err == nil {
		t.Fatal("expected error for nil config")
	}

	if err := validTestConfig().Validate(); err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}

	mutations := []struct {
		name   string
		mutate func(*Config)
	}{
		{"bad checkpoint type", func(c *Config) { c.Dcp.Checkpoint.Type = "invalid" }},
		{"empty hosts", func(c *Config) { c.Couchbase.Hosts = nil }},
		{"whitespace host", func(c *Config) { c.Couchbase.Hosts = []string{" localhost:8091"} }},
		{"control char host", func(c *Config) { c.Couchbase.Hosts = []string{"localhost:8091\n"} }},
		{"invalid utf8 host", func(c *Config) { c.Couchbase.Hosts = []string{"\xff"} }},
		{"empty bucket", func(c *Config) { c.Couchbase.BucketName = "  " }},
		{"control char bucket", func(c *Config) { c.Couchbase.BucketName = "b\x00" }},
		{"control char user", func(c *Config) { c.Couchbase.Username = "u\t" }},
		{"control char pass", func(c *Config) { c.Couchbase.Password = "p\x7f" }},
		{"control char rootCA", func(c *Config) { c.Couchbase.RootCAPath = "/tmp/ca\r" }},
		{"non-positive conn timeout", func(c *Config) { c.Couchbase.ConnectionTimeout = 0 }},
		{"zero conn buffer", func(c *Config) { c.Couchbase.ConnectionBufferSize = 0 }},
		{"batchSizeLimit too small", func(c *Config) { c.Couchbase.BatchSizeLimit = 0 }},
		{"batchSizeLimit too large", func(c *Config) { c.Couchbase.BatchSizeLimit = maxBatchSizeLimit + 1 }},
		{"invalid byte limit", func(c *Config) { c.Couchbase.BatchByteSizeLimit = "nope" }},
		{"zero batch ticker", func(c *Config) { c.Couchbase.BatchTickerDuration = 0 }},
		{"concurrentRequest too small", func(c *Config) { c.Couchbase.ConcurrentRequest = 0 }},
		{"concurrentRequest too large", func(c *Config) { c.Couchbase.ConcurrentRequest = maxConcurrentRequest + 1 }},
		{"pool size too small", func(c *Config) { c.Couchbase.WritePoolSizePerNode = 0 }},
		{"pool size too large", func(c *Config) { c.Couchbase.WritePoolSizePerNode = maxPoolSizePerNode + 1 }},
		{"inflight too small", func(c *Config) { c.Couchbase.MaxInflightRequests = 0 }},
		{"inflight too large", func(c *Config) { c.Couchbase.MaxInflightRequests = maxInflightLimit + 1 }},
		{"zero requestTimeout", func(c *Config) { c.Couchbase.RequestTimeout = 0 }},
		{"bad scopeName dot", func(c *Config) { c.Couchbase.ScopeName = "a.b" }},
		{"bad collectionName empty", func(c *Config) { c.Couchbase.CollectionName = "" }},
		{"bad collectionName long", func(c *Config) { c.Couchbase.CollectionName = strings.Repeat("a", maxScopeCollLen+1) }},
		{"mapping empty key", func(c *Config) { c.Couchbase.CollectionMapping = map[string]string{"": "orders"} }},
		{"mapping empty val", func(c *Config) { c.Couchbase.CollectionMapping = map[string]string{"orders": " "} }},
		{"mapping bad src", func(c *Config) { c.Couchbase.CollectionMapping = map[string]string{"a.b.c": "orders"} }},
		{"mapping bad dst", func(c *Config) { c.Couchbase.CollectionMapping = map[string]string{"orders": "a.b.c"} }},
		{"rejection bucket whitespace", func(c *Config) { c.Couchbase.RejectionLog.BucketName = "   " }},
		{"rejection bucket control", func(c *Config) { c.Couchbase.RejectionLog.BucketName = "dlq\n" }},
		{"rejection scope dot", func(c *Config) { c.Couchbase.RejectionLog.ScopeName = "a.b" }},
		{"rejection coll control", func(c *Config) { c.Couchbase.RejectionLog.CollectionName = "c\x01" }},
		{"rejection prefix control", func(c *Config) { c.Couchbase.RejectionLog.KeyPrefix = "p\x00" }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validTestConfig()
			tc.mutate(cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}

	// ValidateRuntime succeeds without hosts/bucket (used with injected Client).
	rt := Couchbase{}
	cfg := Config{Couchbase: rt}
	cfg.ApplyDefaults()
	if err := cfg.Couchbase.ValidateRuntime(); err != nil {
		t.Fatalf("expected ValidateRuntime to pass without hosts/bucket, got %v", err)
	}
}

func TestSplitScopeCollection(t *testing.T) {
	scope, coll, err := SplitScopeCollection("orders", "shop")
	if err != nil || scope != "shop" || coll != "orders" {
		t.Fatalf("got (%q,%q,%v)", scope, coll, err)
	}
	scope, coll, err = SplitScopeCollection("orders", "")
	if err != nil || scope != DefaultScopeName || coll != "orders" {
		t.Fatalf("got (%q,%q,%v)", scope, coll, err)
	}
	scope, coll, err = SplitScopeCollection("audit.events", "shop")
	if err != nil || scope != "audit" || coll != "events" {
		t.Fatalf("got (%q,%q,%v)", scope, coll, err)
	}
	for _, bad := range []string{"", " orders", "a.b.c", ".orders", "scope.", "bad\x01"} {
		if _, _, err := SplitScopeCollection(bad, "shop"); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestParseBatchByteSizeLimit(t *testing.T) {
	good := []struct {
		raw  any
		want int64
	}{
		{1024, 1024},
		{int64(2048), 2048},
		{uint64(4096), 4096},
		{float64(8192), 8192},
		{"512", 512},
		{"512b", 512},
		{"2k", 2 << 10},
		{"2kb", 2 << 10},
		{"2KiB", 2 << 10},
		{"10m", 10 << 20},
		{"10MB", 10 << 20},
		{"10MiB", 10 << 20},
		{"1g", 1 << 30},
		{"1gb", 1 << 30},
		{"1GiB", 1 << 30},
	}
	for _, tc := range good {
		got, err := ParseBatchByteSizeLimit(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("ParseBatchByteSizeLimit(%v)=(%d,%v) want %d", tc.raw, got, err, tc.want)
		}
	}

	bad := []any{
		nil,
		0,
		-1,
		int64(maxBatchByteSize + 1),
		uint64(math.MaxUint64),
		math.NaN(),
		math.Inf(1),
		1.5,
		"",
		"   ",
		"0mb",
		"-5mb",
		"2gb",
		"abc",
		struct{}{},
	}
	for _, raw := range bad {
		if _, err := ParseBatchByteSizeLimit(raw); err == nil {
			t.Errorf("expected error for %#v", raw)
		}
	}
}

func TestSanitizeCredentialsAndRedaction(t *testing.T) {
	if got := SanitizeCredentialsInText(""); got != "" {
		t.Fatalf("expected empty, got %q", got)
	}
	if got := SanitizeCredentialsInText("plain error without urls"); got != "plain error without urls" {
		t.Fatalf("unexpected change: %q", got)
	}

	cases := []struct {
		in      string
		forbid  string
		contain string
	}{
		{
			in:      "dial couchbase://admin:s3cr3t@cb.local:8091/default failed",
			forbid:  "s3cr3t",
			contain: "cb.local:8091/default",
		},
		{
			in:      "error (http://tokenonly@host.local:8091/pools), retry https://u:p(1)[2]{3}@h2:8091/ok.",
			forbid:  "tokenonly",
			contain: "*****@host.local:8091/pools)",
		},
		{
			in:      `wrapped \"couchbases://bob:pa%zz@bad host:11207\" done`,
			forbid:  "pa%zz",
			contain: "bob:*****@bad",
		},
		{
			in:      "unparseable user only couchbase://tok%zz@cb:8091; ok",
			forbid:  "tok%zz",
			contain: "*****@cb:8091; ok",
		},
		{
			in:      "keep clean https://public.example.com/a(b)[c]{d} and scrub https://u:pw@priv.example.com/x",
			forbid:  "pw",
			contain: "https://public.example.com/a(b)[c]{d}",
		},
	}
	for _, tc := range cases {
		got := SanitizeCredentialsInText(tc.in)
		if strings.Contains(got, tc.forbid) {
			t.Errorf("secret %q leaked in %q", tc.forbid, got)
		}
		if !strings.Contains(got, tc.contain) {
			t.Errorf("expected %q to contain %q", got, tc.contain)
		}
	}

	cfg := validTestConfig()
	cfg.Couchbase.Hosts = []string{"couchbase://targetu:targetpw@cb:8091"}
	cfg.Dcp.API.AuthToken = "api-token-secret"
	cfg.Dcp.Metadata.Config = map[string]string{
		"bucket":    "meta",
		"password":  "meta-pass",
		"apiSecret": "meta-secret",
		"token":     "meta-token",
		"accessKey": "meta-key",
		"endpoint":  "https://eu:epw@meta.local",
		"empty":     "",
	}

	rendered := cfg.String()
	for _, secret := range []string{
		"super-secret-pass", "src-secret-pass", "srcsecret", "targetpw",
		"api-token-secret", "meta-pass", "meta-secret", "meta-token", "meta-key", "epw",
	} {
		if strings.Contains(rendered, secret) {
			t.Fatalf("secret %q leaked in Config.String(): %s", secret, rendered)
		}
	}
	if !json.Valid([]byte(rendered)) {
		t.Fatalf("Config.String() is not valid JSON: %s", rendered)
	}
	if got := cfg.LogValue().String(); got != rendered {
		t.Fatalf("Config.LogValue() mismatch")
	}
	cbStr := cfg.Couchbase.String()
	if strings.Contains(cbStr, "super-secret-pass") || strings.Contains(cbStr, "targetpw") {
		t.Fatalf("Couchbase.String() leaked secret: %s", cbStr)
	}
	if got := cfg.Couchbase.LogValue().String(); got != cbStr {
		t.Fatalf("Couchbase.LogValue() mismatch")
	}
	if orig := cfg.Couchbase.Password; orig != "super-secret-pass" {
		t.Fatalf("redaction mutated original config password: %q", orig)
	}
	if sanitizeHostsForLog(nil) != nil {
		t.Fatal("expected nil slice for nil hosts")
	}
}
