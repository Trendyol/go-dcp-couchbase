package couchbase

import (
	"time"

	"github.com/couchbase/gocbcore/v10"
)

type CbAction string

// PathValue keeps its two-field positional literal layout for backward compatibility.
type PathValue struct {
	Path  []byte
	Value []byte
}

const (
	Set           CbAction = "Set"
	Delete        CbAction = "Delete"
	MutateIn      CbAction = "MutateIn"
	MultiMutateIn CbAction = "MultiMutateIn"
	DeletePath    CbAction = "DeletePath"
	ArrayAppend   CbAction = "ArrayAppend"
	Increment     CbAction = "Increment"
)

// CBActionDocument describes a target Couchbase KV mutation or sub-document operation.
// Optional ScopeName and CollectionName override collectionMapping and default target settings.
type CBActionDocument struct {
	EventTime         time.Time
	Cas               *uint64
	Type              CbAction
	ScopeName         string
	CollectionName    string
	Path              []byte
	Source            []byte
	ID                []byte
	PathValues        []PathValue
	SubDocOps         []gocbcore.SubDocOp
	Size              int
	Initial           uint64
	Delta             uint64
	Expiry            uint32
	DocumentFlags     uint32
	PreserveExpiry    bool
	DisableAutoCreate bool
}

func (doc *CBActionDocument) SetCas(cas uint64) {
	doc.Cas = &cas
}

func (doc *CBActionDocument) SetExpiry(expiry uint32) {
	doc.Expiry = expiry
}

func (doc *CBActionDocument) SetPreserveExpiry(preserveExpiry bool) {
	doc.PreserveExpiry = preserveExpiry
}

// SetDocumentFlags sets the common flags for a full-document operation.
// This allows for explicit control over the document's data format.
func (doc *CBActionDocument) SetDocumentFlags(flags uint32) *CBActionDocument {
	doc.DocumentFlags = flags
	return doc
}

func (doc *CBActionDocument) SetDisableAutoCreate(value bool) {
	doc.DisableAutoCreate = value
}

// SetScopeName overrides the target Couchbase scope for this action.
func (doc *CBActionDocument) SetScopeName(scopeName string) *CBActionDocument {
	doc.ScopeName = scopeName
	return doc
}

// SetCollectionName overrides the target Couchbase collection for this action.
func (doc *CBActionDocument) SetCollectionName(collectionName string) *CBActionDocument {
	doc.CollectionName = collectionName
	return doc
}

// EffectiveSize returns Size when populated, otherwise estimates byte size from fields.
func (doc *CBActionDocument) EffectiveSize() int {
	if doc == nil {
		return 0
	}
	if doc.Size > 0 {
		return doc.Size
	}
	n := len(doc.ID) + len(doc.Path) + len(doc.Source)
	for _, pv := range doc.PathValues {
		n += len(pv.Path) + len(pv.Value)
	}
	for _, op := range doc.SubDocOps {
		n += len(op.Path) + len(op.Value)
	}
	return n
}

func NewDeleteAction(key []byte) CBActionDocument {
	return CBActionDocument{
		ID:   key,
		Type: Delete,
		Size: len(key),
	}
}

func NewSetAction(key []byte, source []byte) CBActionDocument {
	return CBActionDocument{
		ID:     key,
		Source: source,
		Type:   Set,
		Size:   len(key) + len(source),
	}
}

func NewMultiMutateInAction(key []byte, pathValues []PathValue) CBActionDocument {
	size := len(key)
	for _, pv := range pathValues {
		size += len(pv.Path) + len(pv.Value)
	}

	return CBActionDocument{
		ID:         key,
		PathValues: pathValues,
		Type:       MultiMutateIn,
		Size:       size,
	}
}

func NewMultiMutateInActionWithOps(key []byte, ops []gocbcore.SubDocOp) CBActionDocument {
	size := len(key)
	for _, op := range ops {
		size += len(op.Path) + len(op.Value)
	}

	return CBActionDocument{
		ID:        key,
		Type:      MultiMutateIn,
		SubDocOps: ops,
		Size:      size,
	}
}

func NewMutateInAction(key []byte, path []byte, source []byte) CBActionDocument {
	return CBActionDocument{
		ID:     key,
		Source: source,
		Type:   MutateIn,
		Path:   path,
		Size:   len(key) + len(path) + len(source),
	}
}

func NewDeletePathAction(key []byte, path []byte) CBActionDocument {
	return CBActionDocument{
		ID:   key,
		Type: DeletePath,
		Path: path,
		Size: len(key) + len(path),
	}
}

func NewIncrementAction(key []byte, initial uint64, delta uint64) CBActionDocument {
	return CBActionDocument{
		ID:      key,
		Type:    Increment,
		Initial: initial,
		Delta:   delta,
		Size:    len(key),
	}
}

func NewArrayAppendAction(key []byte, path []byte, source []byte) CBActionDocument {
	return CBActionDocument{
		ID:     key,
		Source: source,
		Type:   ArrayAppend,
		Path:   path,
		Size:   len(key) + len(path) + len(source),
	}
}
