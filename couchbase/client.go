package couchbase

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Trendyol/go-dcp-couchbase/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
	"github.com/couchbase/gocbcore/v10/memd"
)

// Client defines low-level target Couchbase KV operations.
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

var sharedRetryStrategy = gocbcore.NewBestEffortRetryStrategy(nil)

type client struct {
	agent     *gocbcore.Agent
	config    *config.Couchbase
	closeOnce sync.Once
}

func (s *client) Connect() error {
	if s.config == nil {
		return errors.New("couchbase client: config cannot be nil")
	}
	maxQueue := max(s.config.MaxInflightRequests, 2048)
	agent, err := dcpCouchbase.CreateAgent(
		s.config.Hosts, s.config.BucketName, s.config.Username, s.config.Password,
		s.config.SecureConnection, s.config.RootCAPath,
		maxQueue, s.config.WritePoolSizePerNode,
		s.config.ConnectionBufferSize, s.config.ConnectionTimeout,
	)
	if err != nil {
		sanitized := config.SanitizeCredentialsInText(err.Error())
		logger.Log.Error("error while connect to target bucket", "error", sanitized)
		return errors.New(sanitized)
	}

	s.agent = agent
	logger.Log.Info("connected to target bucket", "hosts", sanitizeHosts(s.config.Hosts), "bucket", s.config.BucketName)
	return nil
}

func sanitizeHosts(hosts []string) []string {
	out := make([]string, len(hosts))
	for i, h := range hosts {
		out[i] = config.SanitizeCredentialsInText(h)
	}
	return out
}

func (s *client) GetAgent() *gocbcore.Agent {
	if s == nil {
		return nil
	}
	return s.agent
}

func bindOpCancel(ctx context.Context, op gocbcore.PendingOp, done *func() bool) {
	if ctx == nil || op == nil || ctx.Done() == nil {
		return
	}
	*done = context.AfterFunc(ctx, func() {
		op.Cancel()
	})
}

func (s *client) resolveScopeCollection(action *CBActionDocument) (scope, coll string) {
	scope = action.ScopeName
	if scope == "" && s.config != nil {
		scope = s.config.ScopeName
	}
	if scope == "" {
		scope = config.DefaultScopeName
	}
	coll = action.CollectionName
	if coll == "" && s.config != nil {
		coll = s.config.CollectionName
	}
	if coll == "" {
		coll = config.DefaultCollectionName
	}
	return scope, coll
}

func subdocFlagsForAction(disableAutoCreate bool) memd.SubdocDocFlag {
	if disableAutoCreate {
		return memd.SubdocDocFlagNone
	}
	return memd.SubdocDocFlagMkDoc
}

func (s *client) mutateIn(
	ctx context.Context,
	opts gocbcore.MutateInOptions,
	cb gocbcore.MutateInCallback,
) error {
	if s.agent == nil {
		return errors.New("couchbase client: not connected")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	opts.Deadline = deadline
	opts.RetryStrategy = sharedRetryStrategy

	var stopCancel func() bool
	var mu sync.Mutex
	completed := false
	op, err := s.agent.MutateIn(opts, func(res *gocbcore.MutateInResult, opErr error) {
		mu.Lock()
		completed = true
		stop := stopCancel
		mu.Unlock()
		if stop != nil {
			stop()
		}
		cb(res, opErr)
	})
	if err != nil {
		return err
	}
	mu.Lock()
	if !completed {
		bindOpCancel(ctx, op, &stopCancel)
	}
	mu.Unlock()
	return nil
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
		ScopeName:      scopeName,
		CollectionName: collectionName,
	}
	if cas != nil {
		options.Cas = *cas
	}
	return s.mutateIn(ctx, options, cb)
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
		ScopeName:      scopeName,
		CollectionName: collectionName,
	}
	if cas != nil {
		options.Cas = *cas
	}
	return s.mutateIn(ctx, options, cb)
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
		ScopeName:      scopeName,
		CollectionName: collectionName,
	}
	if cas != nil {
		options.Cas = *cas
	}
	return s.mutateIn(ctx, options, cb)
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
		ScopeName:      scopeName,
		CollectionName: collectionName,
	}
	if cas != nil {
		options.Cas = *cas
	}
	return s.mutateIn(ctx, options, cb)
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
	if s.agent == nil {
		return errors.New("couchbase client: not connected")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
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
		RetryStrategy:  sharedRetryStrategy,
	}
	if cas != nil {
		options.Cas = *cas
	}

	var stopCancel func() bool
	var mu sync.Mutex
	completed := false
	op, err := s.agent.Increment(options, func(res *gocbcore.CounterResult, opErr error) {
		mu.Lock()
		completed = true
		stop := stopCancel
		mu.Unlock()
		if stop != nil {
			stop()
		}
		cb(res, opErr)
	})
	if err != nil {
		return err
	}
	mu.Lock()
	if !completed {
		bindOpCancel(ctx, op, &stopCancel)
	}
	mu.Unlock()
	return nil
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
	if s.agent == nil {
		return errors.New("couchbase client: not connected")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	var stopCancel func() bool
	var mu sync.Mutex
	completed := false
	op, err := s.agent.Set(gocbcore.SetOptions{
		Key:            id,
		Value:          value,
		Flags:          flags,
		Deadline:       deadline,
		Expiry:         expiry,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  sharedRetryStrategy,
	}, func(res *gocbcore.StoreResult, opErr error) {
		mu.Lock()
		completed = true
		stop := stopCancel
		mu.Unlock()
		if stop != nil {
			stop()
		}
		cb(res, opErr)
	})
	if err != nil {
		return err
	}
	mu.Lock()
	if !completed {
		bindOpCancel(ctx, op, &stopCancel)
	}
	mu.Unlock()
	return nil
}

func (s *client) DeleteDocument(ctx context.Context,
	scopeName string,
	collectionName string,
	id []byte,
	cas *gocbcore.Cas,
	cb gocbcore.DeleteCallback,
) error {
	if s.agent == nil {
		return errors.New("couchbase client: not connected")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	options := gocbcore.DeleteOptions{
		Key:            id,
		Deadline:       deadline,
		ScopeName:      scopeName,
		CollectionName: collectionName,
		RetryStrategy:  sharedRetryStrategy,
	}
	if cas != nil {
		options.Cas = *cas
	}
	var stopCancel func() bool
	var mu sync.Mutex
	completed := false
	op, err := s.agent.Delete(options, func(res *gocbcore.DeleteResult, opErr error) {
		mu.Lock()
		completed = true
		stop := stopCancel
		mu.Unlock()
		if stop != nil {
			stop()
		}
		cb(res, opErr)
	})
	if err != nil {
		return err
	}
	mu.Lock()
	if !completed {
		bindOpCancel(ctx, op, &stopCancel)
	}
	mu.Unlock()
	return nil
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
		ScopeName:      scopeName,
		CollectionName: collectionName,
	}
	if cas != nil {
		options.Cas = *cas
	}
	return s.mutateIn(ctx, options, cb)
}

func (s *client) Execute(ctx context.Context, action *CBActionDocument, callback func(error)) {
	if action == nil {
		callback(errors.New("couchbase client: action cannot be nil"))
		return
	}
	scopeName, collectionName := s.resolveScopeCollection(action)
	casPtr := (*gocbcore.Cas)(action.Cas)

	var err error
	switch action.Type {
	case Set:
		err = s.CreateDocument(ctx, scopeName, collectionName,
			action.ID, action.Source, action.DocumentFlags, action.Expiry,
			func(_ *gocbcore.StoreResult, opErr error) { callback(opErr) })
	case MutateIn:
		err = s.CreatePath(ctx, scopeName, collectionName,
			action.ID, action.Path, action.Source, subdocFlagsForAction(action.DisableAutoCreate),
			casPtr, action.Expiry, action.PreserveExpiry,
			func(_ *gocbcore.MutateInResult, opErr error) { callback(opErr) })
	case MultiMutateIn:
		err = s.CreateMultiMutateSubDocPaths(ctx, scopeName, collectionName,
			action.ID, action.PathValues, action.SubDocOps, subdocFlagsForAction(action.DisableAutoCreate),
			casPtr, action.Expiry, action.PreserveExpiry,
			func(_ *gocbcore.MutateInResult, opErr error) { callback(opErr) })
	case ArrayAppend:
		err = s.ArrayAppend(ctx, scopeName, collectionName,
			action.ID, action.Path, action.Source, subdocFlagsForAction(action.DisableAutoCreate),
			casPtr, action.Expiry, action.PreserveExpiry,
			func(_ *gocbcore.MutateInResult, opErr error) { callback(opErr) })
	case DeletePath:
		err = s.DeletePath(ctx, scopeName, collectionName,
			action.ID, action.Path, casPtr, action.Expiry, action.PreserveExpiry,
			func(_ *gocbcore.MutateInResult, opErr error) { callback(opErr) })
	case Delete:
		err = s.DeleteDocument(ctx, scopeName, collectionName,
			action.ID, casPtr,
			func(_ *gocbcore.DeleteResult, opErr error) { callback(opErr) })
	case Increment:
		err = s.Increment(ctx, scopeName, collectionName,
			action.ID, action.Delta, action.Initial, casPtr, action.Expiry, action.PreserveExpiry,
			func(_ *gocbcore.CounterResult, opErr error) { callback(opErr) })
	default:
		err = fmt.Errorf("unexpected action type: %v", action.Type)
	}

	if err != nil {
		callback(err)
	}
}

func (s *client) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		if s.agent != nil {
			_ = s.agent.Close()
		}
		if s.config != nil {
			logger.Log.Info("connections closed", "hosts", sanitizeHosts(s.config.Hosts))
		}
	})
}

// NewClient constructs a target Couchbase KV client for cfg.
func NewClient(cfg *config.Couchbase) Client {
	return &client{
		config: cfg,
	}
}
