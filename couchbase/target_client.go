package couchbase

import (
	"context"
	"errors"

	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/couchbase/gocbcore/v10"
)

// GetResult holds the document body and CAS returned by TargetClient.Get.
type GetResult struct {
	Value []byte
	Cas   uint64
}

// GetCallback receives the asynchronous outcome of TargetClient.Get.
type GetCallback = func(*GetResult, error)

// TargetClient provides read access to the default target Couchbase collection inside mappers.
type TargetClient interface {
	Get(ctx context.Context, id []byte, cb GetCallback) error
}

// CollectionTargetClient extends TargetClient with explicit scope/collection lookup support.
type CollectionTargetClient interface {
	TargetClient
	GetFrom(ctx context.Context, scopeName, collectionName string, id []byte, cb GetCallback) error
}

type targetClient struct {
	agent          *gocbcore.Agent
	scopeName      string
	collectionName string
}

func (s *targetClient) Get(ctx context.Context, id []byte, cb GetCallback) error {
	return s.GetFrom(ctx, s.scopeName, s.collectionName, id, cb)
}

func (s *targetClient) GetFrom(
	ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	cb GetCallback,
) error {
	if s == nil || s.agent == nil {
		return errors.New("target client: not connected")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if scopeName == "" {
		scopeName = s.scopeName
	}
	if collectionName == "" {
		collectionName = s.collectionName
	}
	deadline, _ := ctx.Deadline()
	_, err := s.agent.Get(gocbcore.GetOptions{
		Key:            id,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  sharedRetryStrategy,
	}, func(result *gocbcore.GetResult, opErr error) {
		if result == nil || opErr != nil {
			cb(nil, opErr)
			return
		}
		cb(&GetResult{
			Value: result.Value,
			Cas:   uint64(result.Cas),
		}, nil)
	})
	return err
}

// NewTargetClient builds a TargetClient targeting cfg.Couchbase's default scope and collection.
// The returned value also implements CollectionTargetClient.
func NewTargetClient(cfg *config.Config, c Client) TargetClient {
	var agent *gocbcore.Agent
	if c != nil {
		agent = c.GetAgent()
	}
	scope := config.DefaultScopeName
	coll := config.DefaultCollectionName
	if cfg != nil {
		if cfg.Couchbase.ScopeName != "" {
			scope = cfg.Couchbase.ScopeName
		}
		if cfg.Couchbase.CollectionName != "" {
			coll = cfg.Couchbase.CollectionName
		}
	}
	return &targetClient{
		agent:          agent,
		scopeName:      scope,
		collectionName: coll,
	}
}
