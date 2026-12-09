package couchbase

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
)

const (
	maxCouchbaseKeyBytes   = 250
	maxRejectionErrorBytes = 64 * 1024
	maxRejectionSrcBytes   = 512 * 1024
)

type rejectionMetricsProvider interface {
	SnapshotRejectionMetrics() (success, errCount uint64)
}

type rejectionRecord struct {
	Timestamp     string `json:"timestamp"`
	ActionType    string `json:"actionType"`
	ID            string `json:"id"`
	Scope         string `json:"scope"`
	Collection    string `json:"collection"`
	Error         string `json:"error"`
	Source        string `json:"source,omitempty"`
	SourceBase64  string `json:"sourceBase64,omitempty"`
	SourceTrunc   bool   `json:"sourceTruncated,omitempty"`
	ErrorTrunc    bool   `json:"errorTruncated,omitempty"`
	DocumentFlags uint32 `json:"documentFlags,omitempty"`
}

// RejectionLogSinkResponseHandler persists failed target KV actions into a Couchbase
// dead-letter collection configured via couchbase.rejectionLog.
// When rejectionLog.bucketName is empty or equals couchbase.bucketName, it reuses the
// primary target Client connection without opening a second connection pool.
type RejectionLogSinkResponseHandler struct {
	baseCtx        context.Context
	client         Client
	newClientFn    func(*config.Couchbase) Client
	scopeName      string
	collectionName string
	keyPrefix      string
	defaultScope   string
	defaultColl    string
	requestTimeout time.Duration
	expiry         uint32
	includeSource  bool
	ownsClient     bool
	closeOnce      sync.Once
	successTotal   atomic.Uint64
	errorTotal     atomic.Uint64
}

// NewRejectionLogSinkResponseHandler creates a dead-letter SinkResponseHandler for Couchbase.
func NewRejectionLogSinkResponseHandler() *RejectionLogSinkResponseHandler {
	return &RejectionLogSinkResponseHandler{}
}

// OnInit configures the rejection-log target client (reusing primary client when targeting the same bucket).
func (h *RejectionLogSinkResponseHandler) OnInit(ctx *SinkResponseHandlerInitContext) error {
	if h == nil || ctx == nil {
		return errors.New("rejection log handler: init context cannot be nil")
	}
	h.baseCtx = ctx.Context
	if h.baseCtx == nil {
		h.baseCtx = context.Background()
	}
	rl := ctx.Config.RejectionLog
	h.scopeName = rl.ScopeName
	if h.scopeName == "" {
		h.scopeName = config.DefaultScopeName
	}
	h.collectionName = rl.CollectionName
	if h.collectionName == "" {
		h.collectionName = config.DefaultCollectionName
	}
	h.keyPrefix = rl.KeyPrefix
	h.defaultScope = ctx.Config.ScopeName
	h.defaultColl = ctx.Config.CollectionName
	h.expiry = rl.Expiry
	h.includeSource = rl.IncludeSource
	h.requestTimeout = ctx.Config.RequestTimeout
	if h.requestTimeout <= 0 {
		h.requestTimeout = 30 * time.Second
	}

	if rl.BucketName == "" || rl.BucketName == ctx.Config.BucketName {
		if ctx.Client == nil {
			return errors.New("rejection log handler: primary target client is nil")
		}
		h.client = ctx.Client
		h.ownsClient = false
		return nil
	}

	dedicatedCfg := ctx.Config.Clone()
	dedicatedCfg.BucketName = rl.BucketName
	dedicatedCfg.ScopeName = h.scopeName
	dedicatedCfg.CollectionName = h.collectionName
	factory := h.newClientFn
	if factory == nil {
		factory = NewClient
	}
	c := factory(&dedicatedCfg)
	if err := c.Connect(); err != nil {
		return fmt.Errorf("rejection log handler: connect bucket %q: %w", rl.BucketName, err)
	}
	h.client = c
	h.ownsClient = true
	return nil
}

// OnSuccess is a no-op for the rejection log handler.
func (h *RejectionLogSinkResponseHandler) OnSuccess(*SinkResponseHandlerContext) {}

// OnError persists a structured rejection document to Couchbase; panics if dead-letter write fails
// so the failing DCP batch is never acknowledged.
func (h *RejectionLogSinkResponseHandler) OnError(sctx *SinkResponseHandlerContext) {
	if h == nil || sctx == nil || sctx.Action == nil {
		return
	}
	if h.client == nil {
		h.errorTotal.Add(1)
		panic(errors.New("rejection log handler: not initialized"))
	}

	action := sctx.Action
	scope := action.ScopeName
	if scope == "" {
		scope = h.defaultScope
	}
	coll := action.CollectionName
	if coll == "" {
		coll = h.defaultColl
	}

	errText := ""
	if sctx.Err != nil {
		errText = config.SanitizeCredentialsInText(sctx.Err.Error())
	}
	errText, errTrunc := truncateUTF8(errText, maxRejectionErrorBytes)

	rec := rejectionRecord{
		Timestamp:     time.Now().UTC().Format(time.RFC3339Nano),
		ActionType:    string(action.Type),
		ID:            string(action.ID),
		Scope:         scope,
		Collection:    coll,
		Error:         errText,
		ErrorTrunc:    errTrunc,
		DocumentFlags: action.DocumentFlags,
	}
	if h.includeSource && len(action.Source) > 0 {
		src := action.Source
		if len(src) > maxRejectionSrcBytes {
			src = src[:maxRejectionSrcBytes]
			rec.SourceTrunc = true
		}
		if utf8.Valid(src) {
			rec.Source = string(src)
		} else {
			rec.SourceBase64 = base64.StdEncoding.EncodeToString(src)
		}
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		h.errorTotal.Add(1)
		panic(fmt.Errorf("rejection log handler: marshal record: %w", err))
	}

	docKey := buildRejectionKey(h.keyPrefix, action.ID)
	dlAction := NewSetAction(docKey, payload)
	dlAction.ScopeName = h.scopeName
	dlAction.CollectionName = h.collectionName
	dlAction.Expiry = h.expiry
	dlAction.DocumentFlags = gocbcore.EncodeCommonFlags(gocbcore.JSONType, gocbcore.NoCompression)

	parentCtx := h.baseCtx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	writeCtx, cancel := context.WithTimeout(parentCtx, h.requestTimeout)
	defer cancel()

	errCh := make(chan error, 1)
	h.client.Execute(writeCtx, &dlAction, func(writeErr error) {
		errCh <- writeErr
	})
	if writeErr := <-errCh; writeErr != nil {
		h.errorTotal.Add(1)
		sanitized := config.SanitizeCredentialsInText(writeErr.Error())
		logger.Log.Error("failed to write rejection log document", "key", string(docKey), "error", sanitized)
		panic(fmt.Errorf("rejection log handler: write failed for %q: %s", string(docKey), sanitized))
	}
	h.successTotal.Add(1)
}

// Close shuts down any dedicated rejection-log bucket client.
func (h *RejectionLogSinkResponseHandler) Close() {
	if h == nil {
		return
	}
	h.closeOnce.Do(func() {
		if h.ownsClient && h.client != nil {
			h.client.Close()
		}
	})
}

// SnapshotRejectionMetrics returns total succeeded and failed dead-letter writes.
func (h *RejectionLogSinkResponseHandler) SnapshotRejectionMetrics() (success, errCount uint64) {
	if h == nil {
		return 0, 0
	}
	return h.successTotal.Load(), h.errorTotal.Load()
}

func buildRejectionKey(prefix string, id []byte) []byte {
	raw := make([]byte, 0, len(prefix)+len(id))
	raw = append(raw, prefix...)
	raw = append(raw, id...)
	if len(raw) <= maxCouchbaseKeyBytes {
		return raw
	}
	sum := sha256.Sum256(raw)
	suffix := ":" + hex.EncodeToString(sum[:8]) // 17 bytes
	keep := max(maxCouchbaseKeyBytes-len(suffix), 0)
	trimmed, _ := truncateUTF8(string(raw), keep)
	return append([]byte(trimmed), suffix...)
}

func truncateUTF8(s string, maxBytes int) (string, bool) {
	if maxBytes <= 0 {
		return "", len(s) > 0
	}
	if len(s) <= maxBytes {
		return s, false
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
}
