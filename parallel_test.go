package dcpcouchbase

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp"
	"github.com/Trendyol/go-dcp-couchbase/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"

	"github.com/Trendyol/go-dcp-couchbase/couchbase"
	"github.com/Trendyol/go-dcp/models"
)

func TestParallelMappingKeepsSkippedPosition(t *testing.T) {
	second := make(chan struct{})
	c := &connector{}

	c.mapper = func(ev couchbase.EventContext) []couchbase.CBActionDocument {
		if string(ev.Key) == "first" {
			select {
			case <-second:
			case <-time.After(2 * time.Second):
				t.Error("callbacks did not overlap")
			}
			return nil
		}
		close(second)
		return []couchbase.CBActionDocument{{}}
	}
	called := false
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, Workers: 2}, func(batch *models.Batch) error {
		called = true
		got := c.mapParallel(batch)
		if len(got) != 2 || len(got[0]) != 0 || len(got[1]) != 1 {
			t.Fatal("out-of-order mapper results")
		}
		return nil
	})
	for _, key := range []string{"first", "second"} {
		ev := &models.MutationEvent{}
		ev.Key = []byte(key)
		bc.OnMutation(ev)
	}
	if !called {
		t.Fatal("missing batch")
	}
}

func TestHandleBatchParallelCallbacks(t *testing.T) {
	raw, err := newConnector(baseConfig(), connectorOptions{client: &mockCBClient{}, mapper: DefaultMapper, newDcpClientFn: func(*dcpConfig.Dcp, *config.Config, int64, *connector, connectorOptions) (dcp.Dcp, error) {
		return &mockDcp{}, nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	c := raw.(*connector)
	second := make(chan struct{})
	c.mapper = func(ev couchbase.EventContext) []couchbase.CBActionDocument {
		if string(ev.Key) == "first" {
			select {
			case <-second:
			case <-time.After(2 * time.Second):
				t.Error("callbacks did not overlap")
			}
			return nil
		}
		close(second)
		return nil
	}
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, Workers: 2}, c.handleBatch)
	for _, key := range []string{"first", "second"} {
		ev := &models.MutationEvent{}
		ev.Key = []byte(key)
		bc.OnMutation(ev)
	}
	select {
	case <-second:
	default:
		t.Fatal("mapper was not invoked")
	}
}
