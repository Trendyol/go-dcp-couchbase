package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	dcpConfig "github.com/Trendyol/go-dcp/config"
)

const (
	DefaultScopeName      = "_default"
	DefaultCollectionName = "_default"

	defaultConnectionTimeout    = time.Minute
	defaultConnectionBufferSize = uint(20 * 1024 * 1024) // 20 MiB
	defaultWritePoolSizePerNode = 2
	defaultBatchTickerDuration  = time.Second
	defaultBatchSizeLimit       = 2048
	defaultBatchByteSizeLimit   = "10mb"
	defaultConcurrentRequest    = 4
	defaultRequestTimeout       = time.Minute
	defaultRejectionKeyPrefix   = "reject::"
	defaultDCPPriority          = dcpConfig.DcpPriorityHigh

	minBatchSizeLimit    = 1
	maxBatchSizeLimit    = 1_000_000
	maxBatchByteSize     = 1 << 30 // 1 GiB
	minConcurrentRequest = 1
	maxConcurrentRequest = 256
	maxPoolSizePerNode   = 128
	maxInflightLimit     = 1_000_000
	maxScopeCollLen      = 251

	redactedValue = "*****"
)

// RejectionLog configures the built-in RejectionLogSinkResponseHandler dead-letter target.
// When BucketName is empty or matches Couchbase.BucketName, the handler reuses the
// primary target Couchbase connection without opening a second pool.
type RejectionLog struct {
	BucketName     string `yaml:"bucketName" mapstructure:"bucketName"`
	ScopeName      string `yaml:"scopeName" mapstructure:"scopeName"`
	CollectionName string `yaml:"collectionName" mapstructure:"collectionName"`
	KeyPrefix      string `yaml:"keyPrefix" mapstructure:"keyPrefix"`
	Expiry         uint32 `yaml:"expiry" mapstructure:"expiry"`
	IncludeSource  bool   `yaml:"includeSource" mapstructure:"includeSource"`
}

// Couchbase holds target Couchbase cluster connection, batching, pipelining,
// multi-collection routing, and optional rejection-log settings.
type Couchbase struct {
	BatchByteSizeLimit   any               `yaml:"batchByteSizeLimit" mapstructure:"batchByteSizeLimit"`
	CollectionMapping    map[string]string `yaml:"collectionMapping,omitempty" mapstructure:"collectionMapping"`
	RejectionLog         RejectionLog      `yaml:"rejectionLog,omitempty" mapstructure:"rejectionLog"`
	RootCAPath           string            `yaml:"rootCAPath" mapstructure:"rootCAPath"`
	CollectionName       string            `yaml:"collectionName" mapstructure:"collectionName"`
	Username             string            `yaml:"username" mapstructure:"username"`
	Password             string            `yaml:"password" mapstructure:"password"`
	BucketName           string            `yaml:"bucketName" mapstructure:"bucketName"`
	ScopeName            string            `yaml:"scopeName" mapstructure:"scopeName"`
	Hosts                []string          `yaml:"hosts" mapstructure:"hosts"`
	BatchSizeLimit       int               `yaml:"batchSizeLimit" mapstructure:"batchSizeLimit"`
	ConcurrentRequest    int               `yaml:"concurrentRequest" mapstructure:"concurrentRequest"`
	BatchTickerDuration  time.Duration     `yaml:"batchTickerDuration" mapstructure:"batchTickerDuration"`
	WritePoolSizePerNode int               `yaml:"writePoolSizePerNode" mapstructure:"writePoolSizePerNode"`
	MaxInflightRequests  int               `yaml:"maxInflightRequests" mapstructure:"maxInflightRequests"`
	ConnectionTimeout    time.Duration     `yaml:"connectionTimeout" mapstructure:"connectionTimeout"`
	ConnectionBufferSize uint              `yaml:"connectionBufferSize" mapstructure:"connectionBufferSize"`
	RequestTimeout       time.Duration     `yaml:"requestTimeout" mapstructure:"requestTimeout"`
	SecureConnection     bool              `yaml:"secureConnection" mapstructure:"secureConnection"`
}

// Config combines source go-dcp settings with target Couchbase sink settings.
type Config struct {
	Couchbase Couchbase     `yaml:"couchbase" mapstructure:"couchbase"`
	Dcp       dcpConfig.Dcp `yaml:",inline" mapstructure:",squash"`
}

// Clone returns a deep copy of Couchbase so defaulting cannot mutate caller structs.
func (c Couchbase) Clone() Couchbase {
	cp := c
	if c.Hosts != nil {
		cp.Hosts = slices.Clone(c.Hosts)
	}
	if c.CollectionMapping != nil {
		cp.CollectionMapping = maps.Clone(c.CollectionMapping)
	}
	return cp
}

// Clone returns a deep copy of Config.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	cp := &Config{
		Couchbase: c.Couchbase.Clone(),
	}
	if dcpClone := c.Dcp.Clone(); dcpClone != nil {
		cp.Dcp = *dcpClone
	}
	return cp
}

// NormalizeCheckpointType normalizes checkpoint.type to "auto" (default) or "manual".
func NormalizeCheckpointType(cpType string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(cpType)) {
	case "", "auto":
		return "auto", nil
	case "manual":
		return "manual", nil
	default:
		return "", fmt.Errorf("checkpoint.type: invalid value %q (expected \"auto\" or \"manual\")", cpType)
	}
}

// ApplyDefaults populates zero-valued configuration fields with tuned production defaults
// without overwriting caller-supplied non-zero values.
func (c *Config) ApplyDefaults() {
	if c == nil {
		return
	}
	c.Couchbase.applyDefaults()
	if strings.TrimSpace(c.Dcp.Dcp.Config.Priority) == "" {
		c.Dcp.Dcp.Config.Priority = defaultDCPPriority
	}
	if norm, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err == nil {
		c.Dcp.Checkpoint.Type = norm
	}
}

func (c *Couchbase) applyDefaults() {
	if c.ScopeName == "" {
		c.ScopeName = DefaultScopeName
	}
	if c.CollectionName == "" {
		c.CollectionName = DefaultCollectionName
	}
	if c.ConnectionTimeout == 0 {
		c.ConnectionTimeout = defaultConnectionTimeout
	}
	if c.ConnectionBufferSize == 0 {
		c.ConnectionBufferSize = defaultConnectionBufferSize
	}
	if c.WritePoolSizePerNode == 0 {
		c.WritePoolSizePerNode = defaultWritePoolSizePerNode
	}
	if c.BatchTickerDuration == 0 {
		c.BatchTickerDuration = defaultBatchTickerDuration
	}
	if c.BatchSizeLimit == 0 {
		c.BatchSizeLimit = defaultBatchSizeLimit
	}
	if c.ConcurrentRequest == 0 {
		c.ConcurrentRequest = defaultConcurrentRequest
	}
	if c.MaxInflightRequests == 0 {
		c.MaxInflightRequests = max(c.BatchSizeLimit*2, 4096)
	}
	if c.BatchByteSizeLimit == nil || c.BatchByteSizeLimit == "" {
		c.BatchByteSizeLimit = defaultBatchByteSizeLimit
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = defaultRequestTimeout
	}
	if c.RejectionLog.ScopeName == "" {
		c.RejectionLog.ScopeName = DefaultScopeName
	}
	if c.RejectionLog.CollectionName == "" {
		c.RejectionLog.CollectionName = DefaultCollectionName
	}
	if c.RejectionLog.KeyPrefix == "" {
		c.RejectionLog.KeyPrefix = defaultRejectionKeyPrefix
	}
}

// Validate validates checkpoint.type and all target Couchbase fields.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config cannot be nil")
	}
	if _, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err != nil {
		return err
	}
	return c.Couchbase.Validate()
}

// Validate checks target Couchbase connection, pooling, batching, and mapping fields.
func (c Couchbase) Validate() error {
	if err := c.validateConnection(); err != nil {
		return err
	}
	return c.ValidateRuntime()
}

// ValidateRuntime checks batching, pipelining, scope/collection naming, and collectionMapping
// without requiring target hosts/bucket (used when a custom Client is injected).
func (c Couchbase) ValidateRuntime() error {
	if err := c.validateBatchAndPool(); err != nil {
		return err
	}
	if err := validateCollectionName("couchbase.scopeName", c.ScopeName); err != nil {
		return err
	}
	if err := validateCollectionName("couchbase.collectionName", c.CollectionName); err != nil {
		return err
	}
	if err := c.validateCollectionMapping(); err != nil {
		return err
	}
	return c.RejectionLog.Validate()
}

func (c Couchbase) validateConnection() error {
	if len(c.Hosts) == 0 {
		return errors.New("couchbase.hosts: must contain at least one host")
	}
	for i, h := range c.Hosts {
		trimmed := strings.TrimSpace(h)
		if trimmed == "" || trimmed != h || !utf8.ValidString(h) || HasControlChar(h) {
			return fmt.Errorf(
				"couchbase.hosts[%d]: must be a non-empty valid UTF-8 host without whitespace or control characters",
				i,
			)
		}
	}
	if strings.TrimSpace(c.BucketName) == "" {
		return errors.New("couchbase.bucketName: cannot be empty")
	}
	for _, f := range []struct {
		name string
		val  string
	}{
		{"couchbase.bucketName", c.BucketName},
		{"couchbase.username", c.Username},
		{"couchbase.password", c.Password},
		{"couchbase.rootCAPath", c.RootCAPath},
	} {
		if !utf8.ValidString(f.val) || HasControlChar(f.val) {
			return fmt.Errorf("%s: must be valid UTF-8 without control characters", f.name)
		}
	}
	if c.ConnectionTimeout <= 0 {
		return fmt.Errorf("couchbase.connectionTimeout: must be positive (got %v)", c.ConnectionTimeout)
	}
	if c.ConnectionBufferSize == 0 {
		return errors.New("couchbase.connectionBufferSize: must be positive")
	}
	return nil
}

func (c Couchbase) validateBatchAndPool() error {
	if c.BatchSizeLimit < minBatchSizeLimit || c.BatchSizeLimit > maxBatchSizeLimit {
		return fmt.Errorf(
			"couchbase.batchSizeLimit: must be between %d and %d (got %d)",
			minBatchSizeLimit, maxBatchSizeLimit, c.BatchSizeLimit,
		)
	}
	if _, err := ParseBatchByteSizeLimit(c.BatchByteSizeLimit); err != nil {
		return err
	}
	if c.BatchTickerDuration <= 0 {
		return fmt.Errorf("couchbase.batchTickerDuration: must be positive (got %v)", c.BatchTickerDuration)
	}
	if c.ConcurrentRequest < minConcurrentRequest || c.ConcurrentRequest > maxConcurrentRequest {
		return fmt.Errorf(
			"couchbase.concurrentRequest: must be between %d and %d (got %d)",
			minConcurrentRequest, maxConcurrentRequest, c.ConcurrentRequest,
		)
	}
	if c.WritePoolSizePerNode < 1 || c.WritePoolSizePerNode > maxPoolSizePerNode {
		return fmt.Errorf("couchbase.writePoolSizePerNode: must be between 1 and %d (got %d)", maxPoolSizePerNode, c.WritePoolSizePerNode)
	}
	if c.MaxInflightRequests < 1 || c.MaxInflightRequests > maxInflightLimit {
		return fmt.Errorf("couchbase.maxInflightRequests: must be between 1 and %d (got %d)", maxInflightLimit, c.MaxInflightRequests)
	}
	if c.RequestTimeout <= 0 {
		return fmt.Errorf("couchbase.requestTimeout: must be positive (got %v)", c.RequestTimeout)
	}
	return nil
}

func (c Couchbase) validateCollectionMapping() error {
	for src, dst := range c.CollectionMapping {
		if strings.TrimSpace(src) == "" || strings.TrimSpace(dst) == "" {
			return fmt.Errorf("couchbase.collectionMapping: source %q and target %q cannot be empty", src, dst)
		}
		if _, _, err := SplitScopeCollection(src, DefaultScopeName); err != nil {
			return fmt.Errorf("couchbase.collectionMapping[%q]: %w", src, err)
		}
		if _, _, err := SplitScopeCollection(dst, c.ScopeName); err != nil {
			return fmt.Errorf("couchbase.collectionMapping[%q]=%q: %w", src, dst, err)
		}
	}
	return nil
}

// Validate checks RejectionLog scope, collection, bucket, and prefix strings.
func (r RejectionLog) Validate() error {
	if r.BucketName != "" && (!utf8.ValidString(r.BucketName) || HasControlChar(r.BucketName) || strings.TrimSpace(r.BucketName) == "") {
		return errors.New("couchbase.rejectionLog.bucketName: must be valid UTF-8 without control characters")
	}
	if r.ScopeName != "" {
		if err := validateCollectionName("couchbase.rejectionLog.scopeName", r.ScopeName); err != nil {
			return err
		}
	}
	if r.CollectionName != "" {
		if err := validateCollectionName("couchbase.rejectionLog.collectionName", r.CollectionName); err != nil {
			return err
		}
	}
	if !utf8.ValidString(r.KeyPrefix) || HasControlChar(r.KeyPrefix) {
		return errors.New("couchbase.rejectionLog.keyPrefix: must be valid UTF-8 without control characters")
	}
	return nil
}

// SplitScopeCollection parses either "collection" (using defaultScope) or "scope.collection".
func SplitScopeCollection(spec, defaultScope string) (scope, collection string, err error) {
	if strings.TrimSpace(spec) != spec || spec == "" {
		return "", "", fmt.Errorf("invalid collection specifier %q", spec)
	}
	parts := strings.Split(spec, ".")
	switch len(parts) {
	case 1:
		if err := validateCollectionName("collection", parts[0]); err != nil {
			return "", "", err
		}
		if defaultScope == "" {
			defaultScope = DefaultScopeName
		}
		return defaultScope, parts[0], nil
	case 2:
		if err := validateCollectionName("scope", parts[0]); err != nil {
			return "", "", err
		}
		if err := validateCollectionName("collection", parts[1]); err != nil {
			return "", "", err
		}
		return parts[0], parts[1], nil
	default:
		return "", "", fmt.Errorf("invalid collection specifier %q (expected collection or scope.collection)", spec)
	}
}

func validateCollectionName(field, name string) error {
	if name == "" || strings.TrimSpace(name) != name || len(name) > maxScopeCollLen {
		return fmt.Errorf("%s: invalid name %q", field, name)
	}
	if !utf8.ValidString(name) || HasControlChar(name) || strings.ContainsRune(name, '.') {
		return fmt.Errorf("%s: invalid name %q", field, name)
	}
	return nil
}

// HasControlChar reports whether s contains ASCII control characters or DEL.
func HasControlChar(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

// ParseBatchByteSizeLimit parses integer or human-readable byte limits (e.g. "10mb", "512kb").
func ParseBatchByteSizeLimit(raw any) (int64, error) {
	switch v := raw.(type) {
	case nil:
		return 0, errors.New("couchbase.batchByteSizeLimit: cannot be nil")
	case int:
		return checkByteLimit(int64(v))
	case int64:
		return checkByteLimit(v)
	case uint64:
		if v > math.MaxInt64 {
			return 0, fmt.Errorf("couchbase.batchByteSizeLimit: value %d overflows int64", v)
		}
		return checkByteLimit(int64(v))
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, fmt.Errorf("couchbase.batchByteSizeLimit: must be an integer byte count (got %v)", v)
		}
		return checkByteLimit(int64(v))
	case string:
		return parseHumanByteSize(v)
	default:
		return 0, fmt.Errorf("couchbase.batchByteSizeLimit: unsupported type %T", raw)
	}
}

func checkByteLimit(n int64) (int64, error) {
	if n <= 0 || n > maxBatchByteSize {
		return 0, fmt.Errorf("couchbase.batchByteSizeLimit: must be between 1 and %d bytes (got %d)", maxBatchByteSize, n)
	}
	return n, nil
}

func parseHumanByteSize(raw string) (int64, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return 0, errors.New("couchbase.batchByteSizeLimit: cannot be empty")
	}
	unit := int64(1)
	for _, suf := range []struct {
		text string
		mult int64
	}{
		{"gib", 1 << 30},
		{"mib", 1 << 20},
		{"kib", 1 << 10},
		{"gb", 1 << 30},
		{"mb", 1 << 20},
		{"kb", 1 << 10},
		{"g", 1 << 30},
		{"m", 1 << 20},
		{"k", 1 << 10},
		{"b", 1},
	} {
		if strings.HasSuffix(s, suf.text) {
			unit = suf.mult
			s = strings.TrimSpace(strings.TrimSuffix(s, suf.text))
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("couchbase.batchByteSizeLimit: invalid size %q", raw)
	}
	if n <= 0 || n > maxBatchByteSize/unit {
		return 0, fmt.Errorf("couchbase.batchByteSizeLimit: %q exceeds allowed range (1..%d bytes)", raw, maxBatchByteSize)
	}
	return n * unit, nil
}

func (c Couchbase) redacted() Couchbase {
	cp := c.Clone()
	if cp.Password != "" {
		cp.Password = redactedValue
	}
	cp.Hosts = sanitizeHostsForLog(cp.Hosts)
	return cp
}

// MarshalJSON redacts Password and any embedded host credentials.
func (c Couchbase) MarshalJSON() ([]byte, error) {
	type alias Couchbase
	return json.Marshal(alias(c.redacted()))
}

// String renders Couchbase config as redacted JSON.
func (c Couchbase) String() string {
	b, err := c.MarshalJSON()
	if err != nil {
		return "{}"
	}
	return string(b)
}

// LogValue implements slog.LogValuer with credential redaction.
func (c Couchbase) LogValue() slog.Value {
	return slog.StringValue(c.String())
}

// MarshalJSON redacts target Couchbase and source DCP credentials.
func (c Config) MarshalJSON() ([]byte, error) {
	type alias Config
	cp := c.Clone()
	cp.Couchbase = cp.Couchbase.redacted()
	if cp.Dcp.Password != "" {
		cp.Dcp.Password = redactedValue
	}
	if cp.Dcp.API.AuthToken != "" {
		cp.Dcp.API.AuthToken = redactedValue
	}
	cp.Dcp.Hosts = sanitizeHostsForLog(cp.Dcp.Hosts)
	redactMetadataConfig(cp.Dcp.Metadata.Config)
	return json.Marshal(alias(*cp))
}

// String renders Config as redacted JSON.
func (c Config) String() string {
	b, err := c.MarshalJSON()
	if err != nil {
		return "{}"
	}
	return string(b)
}

// LogValue implements slog.LogValuer with credential redaction.
func (c Config) LogValue() slog.Value {
	return slog.StringValue(c.String())
}

func redactMetadataConfig(cfg map[string]string) {
	for k, v := range cfg {
		if v == "" {
			continue
		}
		lk := strings.ToLower(k)
		if strings.Contains(lk, "pass") || strings.Contains(lk, "secret") ||
			strings.Contains(lk, "token") || strings.Contains(lk, "key") {
			cfg[k] = redactedValue
		} else {
			cfg[k] = SanitizeCredentialsInText(v)
		}
	}
}
