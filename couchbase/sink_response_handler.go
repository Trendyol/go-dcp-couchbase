package couchbase

import (
	"context"

	"github.com/Trendyol/go-dcp-couchbase/config"
)

// SinkResponseHandlerInitContext supplies cloned target config and active clients
// during processor initialization to handlers implementing SinkResponseHandlerInitializer.
type SinkResponseHandlerInitContext struct {
	Context      context.Context
	Client       Client
	TargetClient TargetClient
	Config       config.Couchbase
}

// SinkResponseHandlerContext describes the result of a single target KV operation.
type SinkResponseHandlerContext struct {
	TargetClient
	Action *CBActionDocument
	Retry  func(context.Context) error
	Err    error
}

// SinkResponseHandler receives per-action write outcomes.
// If OnError panics, the batch is NOT acknowledged and DCP replays from the last checkpoint.
type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseHandlerContext)
	OnError(ctx *SinkResponseHandlerContext)
}

// SinkResponseHandlerInitializer is an optional hook invoked once during NewProcessor.
type SinkResponseHandlerInitializer interface {
	OnInit(ctx *SinkResponseHandlerInitContext) error
}

// SinkResponseHandlerCloser is an optional hook invoked when the processor shuts down.
type SinkResponseHandlerCloser interface {
	Close()
}
