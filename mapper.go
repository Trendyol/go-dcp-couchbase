package dcpcouchbase

import (
	"strings"

	"github.com/Trendyol/go-dcp-couchbase/config"
	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	"github.com/Trendyol/go-dcp/models"
)

// Mapper translates a single Couchbase DCP event into zero or more target KV actions.
type Mapper func(ctx couchbase.EventContext) []couchbase.CBActionDocument

// BatchMapper translates an owned micro-batch of DCP events at once.
// Returned outer slice entries map 1:1 to batch.Items; nil/empty entries or a shorter
// slice skip those items. Callers must treat batch.Items as read-only and must not
// call batch.Ack or batch.Commit directly.
type BatchMapper func(batch *models.Batch) [][]couchbase.CBActionDocument

// DefaultMapper writes mutations via Set and removes deletions/expirations via Delete.
func DefaultMapper(ctx couchbase.EventContext) []couchbase.CBActionDocument {
	if ctx.ListenerTrace != nil {
		defaultMapperRootTrace := ctx.CreateChildTrace("DefaultMapper", map[string]any{})
		defer defaultMapperRootTrace.Finish()
	}

	if ctx.IsMutated {
		return []couchbase.CBActionDocument{couchbase.NewSetAction(ctx.Key, ctx.Value)}
	}
	if ctx.IsDeleted || ctx.IsExpired {
		return []couchbase.CBActionDocument{couchbase.NewDeleteAction(ctx.Key)}
	}
	return nil
}

type targetCollection struct {
	scope      string
	collection string
}

type collectionMappingIndex struct {
	entries      map[string]targetCollection
	defaultScope string
	defaultColl  string
	hasQualified bool
}

func newCollectionMappingIndex(cfg config.Couchbase) *collectionMappingIndex {
	defScope := cfg.ScopeName
	if defScope == "" {
		defScope = config.DefaultScopeName
	}
	defColl := cfg.CollectionName
	if defColl == "" {
		defColl = config.DefaultCollectionName
	}
	idx := &collectionMappingIndex{
		defaultScope: defScope,
		defaultColl:  defColl,
	}
	if len(cfg.CollectionMapping) == 0 {
		return idx
	}
	idx.entries = make(map[string]targetCollection, len(cfg.CollectionMapping))
	for src, dst := range cfg.CollectionMapping {
		scope, coll, err := config.SplitScopeCollection(dst, defScope)
		if err != nil {
			continue
		}
		if strings.ContainsRune(src, '.') {
			idx.hasQualified = true
		}
		idx.entries[src] = targetCollection{scope: scope, collection: coll}
	}
	return idx
}

func (idx *collectionMappingIndex) resolve(srcScope, srcCollection string) (scope, coll string) {
	if idx == nil {
		return config.DefaultScopeName, config.DefaultCollectionName
	}
	if len(idx.entries) > 0 {
		if idx.hasQualified && srcScope != "" {
			if target, ok := idx.entries[srcScope+"."+srcCollection]; ok {
				return target.scope, target.collection
			}
		}
		if target, ok := idx.entries[srcCollection]; ok {
			return target.scope, target.collection
		}
	}
	return idx.defaultScope, idx.defaultColl
}

func (idx *collectionMappingIndex) applyToActions(srcScope, srcCollection string, actions []couchbase.CBActionDocument) {
	if len(actions) == 0 || idx == nil {
		return
	}
	resolved := false
	var targetScope, targetColl string
	for i := range actions {
		if actions[i].ScopeName != "" && actions[i].CollectionName != "" {
			continue
		}
		if !resolved {
			targetScope, targetColl = idx.resolve(srcScope, srcCollection)
			resolved = true
		}
		if actions[i].ScopeName == "" {
			actions[i].ScopeName = targetScope
		}
		if actions[i].CollectionName == "" {
			actions[i].CollectionName = targetColl
		}
	}
}
