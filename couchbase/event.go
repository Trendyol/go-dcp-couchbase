package couchbase

import (
	"time"

	"github.com/couchbase/gocbcore/v10"
)

// Event describes a single Couchbase DCP event delivered to a Mapper.
type Event struct {
	EventTime      time.Time
	ScopeName      string
	CollectionName string
	Key            []byte
	Value          []byte
	Cas            uint64
	SeqNo          uint64
	RevNo          uint64
	VbUuid         gocbcore.VbUUID
	VbID           uint16
	IsDeleted      bool
	IsExpired      bool
	IsMutated      bool
}

// NewDeleteEvent builds a deletion Event preserving the original constructor signature.
func NewDeleteEvent(
	key []byte, value []byte,
	collectionName string, eventTime time.Time, cas uint64, vbID uint16, seqNo uint64, revNo uint64,
) Event {
	return Event{
		Key:            key,
		Value:          value,
		IsDeleted:      true,
		CollectionName: collectionName,
		EventTime:      eventTime,
		Cas:            cas,
		VbID:           vbID,
		RevNo:          revNo,
		SeqNo:          seqNo,
	}
}

// NewExpireEvent builds an expiration Event preserving the original constructor signature.
func NewExpireEvent(
	key []byte, value []byte,
	collectionName string, eventTime time.Time, cas uint64, vbID uint16, seqNo uint64, revNo uint64,
) Event {
	return Event{
		Key:            key,
		Value:          value,
		IsExpired:      true,
		CollectionName: collectionName,
		EventTime:      eventTime,
		Cas:            cas,
		VbID:           vbID,
		RevNo:          revNo,
		SeqNo:          seqNo,
	}
}

// NewMutateEvent builds a mutation Event preserving the original constructor signature.
func NewMutateEvent(
	key []byte, value []byte,
	collectionName string, eventTime time.Time, cas uint64, vbID uint16, seqNo uint64, revNo uint64,
) Event {
	return Event{
		Key:            key,
		Value:          value,
		IsMutated:      true,
		CollectionName: collectionName,
		EventTime:      eventTime,
		Cas:            cas,
		VbID:           vbID,
		RevNo:          revNo,
		SeqNo:          seqNo,
	}
}
