package couchbase

import (
	"context"
	"fmt"

	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

type Client interface {
	Connect() error
	GetAgent() *gocbcore.Agent
	CreatePath(ctx context.Context,
		scopeName string,
		collectionName string,
		id []byte,
		path []byte,
		value []byte,
		flags memd.SubdocDocFlag,
		cas *gocbcore.Cas,
		expiry uint32,
		preserveExpiry bool,
		cb gocbcore.MutateInCallback,
	) error
	CreateDocument(ctx context.Context,
		scopeName string,
		collectionName string,
		id []byte,
		value []byte,
		flags uint32,
		expiry uint32,
		cb gocbcore.StoreCallback,
	) error
	DeleteDocument(ctx context.Context,
		scopeName string,
		collectionName string,
		id []byte,
		cas *gocbcore.Cas,
		cb gocbcore.DeleteCallback,
	) error
	DeletePath(ctx context.Context,
		scopeName string,
		collectionName string,
		id []byte,
		path []byte,
		cas *gocbcore.Cas,
		expiry uint32,
		preserveExpiry bool,
		cb gocbcore.MutateInCallback,
	) error
	ArrayAppend(ctx context.Context,
		scopeName string,
		collectionName string,
		id []byte,
		path []byte,
		value []byte,
		flags memd.SubdocDocFlag,
		cas *gocbcore.Cas,
		expiry uint32,
		preserveExpiry bool,
		cb gocbcore.MutateInCallback,
	) error
	Increment(ctx context.Context,
		scopeName string,
		collectionName string,
		id []byte,
		delta uint64,
		initial uint64,
		cas *gocbcore.Cas,
		expiry uint32,
		preserveExpiry bool,
		cb gocbcore.CounterCallback,
	) error
	Execute(ctx context.Context, action *CBActionDocument, callback func(err error))
	Close()
}

type client struct {
	agent  *gocbcore.Agent
	config *config.Couchbase
}

func (s *client) Connect() error {
	agent, err := couchbase.CreateAgent(
		s.config.Hosts, s.config.BucketName, s.config.Username, s.config.Password,
		s.config.SecureConnection, s.config.RootCAPath,
		s.config.MaxInflightRequests, s.config.WritePoolSizePerNode,
		s.config.ConnectionBufferSize, s.config.ConnectionTimeout,
	)
	if err != nil {
		logger.Log.Error("error while connect to target bucket", "error", err)
		return err
	}

	s.agent = agent

	logger.Log.Info("connected to target bucket", "hosts", s.config.Hosts, "bucket", s.config.BucketName)
	return nil
}

func (s *client) GetAgent() *gocbcore.Agent {
	return s.agent
}

func (s *client) CreateMultiPath(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	pathValues []PathValue,
	flags memd.SubdocDocFlag,
	cas *gocbcore.Cas,
	expiry uint32,
	preserveExpiry bool,
	cb gocbcore.MutateInCallback,
) error {
	deadline, _ := ctx.Deadline()

	ops := make([]gocbcore.SubDocOp, len(pathValues))

	for i, pv := range pathValues {
		ops[i] = gocbcore.SubDocOp{
			Op:    memd.SubDocOpDictSet,
			Path:  string(pv.Path),
			Value: pv.Value,
		}
	}

	options := gocbcore.MutateInOptions{
		Key:            id,
		Flags:          flags,
		Ops:            ops,
		Expiry:         expiry,
		PreserveExpiry: preserveExpiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.MutateIn(options, cb)

	return err
}

func (s *client) CreateMultiMutateSubDocPaths(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	pathValues []PathValue,
	subDocOps []gocbcore.SubDocOp,
	flags memd.SubdocDocFlag,
	cas *gocbcore.Cas,
	expiry uint32,
	preserveExpiry bool,
	cb gocbcore.MutateInCallback,
) error {
	deadline, _ := ctx.Deadline()

	ops := make([]gocbcore.SubDocOp, len(pathValues), len(pathValues)+len(subDocOps))
	for i, pv := range pathValues {
		ops[i] = gocbcore.SubDocOp{
			Op:    memd.SubDocOpDictSet,
			Path:  string(pv.Path),
			Value: pv.Value,
		}
	}
	ops = append(ops, subDocOps...)

	options := gocbcore.MutateInOptions{
		Key:            id,
		Flags:          flags,
		Ops:            ops,
		Expiry:         expiry,
		PreserveExpiry: preserveExpiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.MutateIn(options, cb)

	return err
}

func (s *client) CreatePath(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	path []byte,
	value []byte,
	flags memd.SubdocDocFlag,
	cas *gocbcore.Cas,
	expiry uint32,
	preserveExpiry bool,
	cb gocbcore.MutateInCallback,
) error {
	deadline, _ := ctx.Deadline()

	options := gocbcore.MutateInOptions{
		Key:   id,
		Flags: flags,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpDictSet,
				Value: value,
				Path:  string(path),
			},
		},
		Expiry:         expiry,
		PreserveExpiry: preserveExpiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.MutateIn(options, cb)

	return err
}

func (s *client) ArrayAppend(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	path []byte,
	value []byte,
	flags memd.SubdocDocFlag,
	cas *gocbcore.Cas,
	expiry uint32,
	preserveExpiry bool,
	cb gocbcore.MutateInCallback,
) error {
	deadline, _ := ctx.Deadline()

	options := gocbcore.MutateInOptions{
		Key:   id,
		Flags: flags,
		Ops: []gocbcore.SubDocOp{
			{
				Op:    memd.SubDocOpArrayPushLast,
				Value: value,
				Path:  string(path),
			},
		},
		Expiry:         expiry,
		PreserveExpiry: preserveExpiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.MutateIn(options, cb)

	return err
}

func (s *client) Increment(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	delta uint64,
	initial uint64,
	cas *gocbcore.Cas,
	expiry uint32,
	preserveExpiry bool,
	cb gocbcore.CounterCallback,
) error {
	deadline, _ := ctx.Deadline()

	options := gocbcore.CounterOptions{
		Key:            id,
		Delta:          delta,
		Initial:        initial,
		Expiry:         expiry,
		CollectionName: collectionName,
		ScopeName:      scopeName,
		Deadline:       deadline,
		PreserveExpiry: preserveExpiry,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.Increment(options, cb)
	return err
}

func (s *client) CreateDocument(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	value []byte,
	flags uint32,
	expiry uint32,
	cb gocbcore.StoreCallback,
) error {
	deadline, _ := ctx.Deadline()

	_, err := s.agent.Set(gocbcore.SetOptions{
		Key:            id,
		Value:          value,
		Flags:          flags,
		Deadline:       deadline,
		Expiry:         expiry,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}, cb)

	return err
}

func (s *client) DeleteDocument(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	cas *gocbcore.Cas,
	cb gocbcore.DeleteCallback,
) error {
	deadline, _ := ctx.Deadline()

	options := gocbcore.DeleteOptions{
		Key:            id,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.Delete(options, cb)

	return err
}

func (s *client) DeletePath(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	path []byte,
	cas *gocbcore.Cas,
	expiry uint32,
	preserveExpiry bool,
	cb gocbcore.MutateInCallback,
) error {
	deadline, _ := ctx.Deadline()

	options := gocbcore.MutateInOptions{
		Key: id,
		Ops: []gocbcore.SubDocOp{
			{
				Op:   memd.SubDocOpDelete,
				Path: string(path),
			},
		},
		Expiry:         expiry,
		PreserveExpiry: preserveExpiry,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  gocbcore.NewBestEffortRetryStrategy(nil),
	}

	if cas != nil {
		options.Cas = *cas
	}

	_, err := s.agent.MutateIn(options, cb)

	return err
}

func (s *client) Execute(ctx context.Context, action *CBActionDocument, callback func(error)) {
	var err error
	casPtr := (*gocbcore.Cas)(action.Cas)

	switch action.Type {
	case Set:
		err = s.CreateDocument(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, action.Source, action.DocumentFlags, action.Expiry,
			func(result *gocbcore.StoreResult, err error) {
				callback(err)
			})
	case MutateIn:
		subDocFlags := memd.SubdocDocFlagMkDoc
		if action.DisableAutoCreate {
			subDocFlags = memd.SubdocDocFlagNone
		}

		err = s.CreatePath(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, action.Path, action.Source, subDocFlags, casPtr, action.Expiry, action.PreserveExpiry,
			func(result *gocbcore.MutateInResult, err error) {
				callback(err)
			})
	case MultiMutateIn:
		subDocFlags := memd.SubdocDocFlagMkDoc
		if action.DisableAutoCreate {
			subDocFlags = memd.SubdocDocFlagNone
		}

		err = s.CreateMultiMutateSubDocPaths(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, action.PathValues, action.SubDocOps, subDocFlags, casPtr, action.Expiry, action.PreserveExpiry,
			func(result *gocbcore.MutateInResult, err error) {
				callback(err)
			})
	case ArrayAppend:
		subDocFlags := memd.SubdocDocFlagMkDoc
		if action.DisableAutoCreate {
			subDocFlags = memd.SubdocDocFlagNone
		}

		err = s.ArrayAppend(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, action.Path, action.Source, subDocFlags, casPtr, action.Expiry, action.PreserveExpiry,
			func(result *gocbcore.MutateInResult, err error) {
				callback(err)
			})
	case DeletePath:
		err = s.DeletePath(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, action.Path, casPtr, action.Expiry, action.PreserveExpiry,
			func(result *gocbcore.MutateInResult, err error) {
				callback(err)
			})
	case Delete:
		err = s.DeleteDocument(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, casPtr,
			func(result *gocbcore.DeleteResult, err error) {
				callback(err)
			})
	case Increment:
		err = s.Increment(ctx, s.config.ScopeName, s.config.CollectionName,
			action.ID, action.Delta, action.Initial, casPtr, action.Expiry, action.PreserveExpiry,
			func(result *gocbcore.CounterResult, err error) {
				callback(err)
			})
	default:
		err = fmt.Errorf("unexpected action type: %v", action.Type)
	}

	if err != nil {
		callback(err)
	}
}

func (s *client) Close() {
	_ = s.agent.Close()
	logger.Log.Info("connections closed", "hosts", s.config.Hosts)
}

func NewClient(config *config.Couchbase) Client {
	return &client{
		agent:  nil,
		config: config,
	}
}
