# Go Dcp Couchbase

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-couchbase/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-couchbase) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-couchbase/badges/coverage.json)](https://github.com/Trendyol/go-dcp-couchbase/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-couchbase.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-couchbase) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-couchbase)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-couchbase)

Stream documents from Couchbase DCP to a target Couchbase bucket in near real-time with [go-dcp](https://github.com/Trendyol/go-dcp) (`BatchConsumer`, at-least-once ack-gated checkpoints).

## Features

* **Pipelined concurrent KV writes** (`concurrentRequest: 4`, `writePoolSizePerNode: 2`) with zero per-document goroutines, strict intra- and cross-batch per-`(scope, collection, key)` ordering, and FIFO offset acknowledgment.
* **Multi-collection routing**: route source collections via `couchbase.collectionMapping` (`scope.collection` or `collection` keys) or override per action with `SetScopeName` / `SetCollectionName`.
* **Rich KV & sub-document actions**: `Set`, `Delete`, `MutateIn`, `MultiMutateIn` (`PathValues` or `SubDocOps`), `DeletePath`, `ArrayAppend`, and `Increment`, plus custom `DocumentFlags`, expiry, CAS, and `preserveExpiry`.
* **Built-in dead-letter handler**: `couchbase.NewRejectionLogSinkResponseHandler()` writes failed actions to `couchbase.rejectionLog` (reusing the primary target connection when targeting the same bucket).
* **Target bucket lookups in mappers**: read from the default collection via `ctx.TargetClient.Get` or any scope/collection via `couchbase.CollectionTargetClient.GetFrom` (also exposed via `connector.GetTargetClient()`).
* **Flexible mapping & graceful shutdown**: per-event `SetMapper` or micro-batch `SetBatchMapper`, plus a 15s bounded shutdown drain that cancels stalled `gocbcore` operations.
* **Hardened config**: upfront validation, safe YAML `${ENV_VAR}` scalar expansion, and redacted credential/URL logging.
* **Horizontal scaling & observability**: all `go-dcp` membership strategies (`Couchbase`, `KubernetesHa`, `Kubernetes StatefulSet`, `Static`) plus 21 Couchbase-sink Prometheus metrics on `/metrics`.

## Benchmarks

**31,591** `travel-sample` JSON docs (`1,145 B` avg, `34.5 MiB` total, `_default._default`), Couchbase `8.0.4` → Couchbase `8.0.4` (finite mode with active Couchbase checkpoint metadata, Ryzen 9 7945HX 8 vCPU, `Go 1.26.0`, non-`-race`). Headline rows are 5-run medians with synchronous bucket flush between runs.

| Configuration (`prio` / `pool` / `conc` / `batch` / `inflight` / `cp`) | Time | Throughput | Speedup vs. `v1.4.0` | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|
| Unmodified `v1.4.0` (`low` / `p1` / `c1` / `2048` / `2048` / `manual`) | 0.778s | 40,603 /s | 1.00× | 275.2 MiB | 196.4 MiB |
| Legacy settings ordered (`low` / `p1` / `c1` / `2048` / `2048` / `manual`) | 0.851s | 37,134 /s | 0.91× | 98.5 MiB | 400.0 MiB |
| Sync high priority (`high` / `p1` / `c1` / `2048` / `2048` / `auto`) | 0.746s | 42,327 /s | 1.04× | 98.5 MiB | 396.3 MiB |
| **Default (`high` / `p2` / `c4` / `2048` / `4096` / `auto`)** | **0.406s** | **77,823 /s** | **1.92×** | **192.7 MiB** | **392.5 MiB** |
| High concurrency (`high` / `p2` / `c8` / `2048` / `4096` / `auto`) | **0.355s** | **88,968 /s** | **2.19×** | **186.7 MiB** | **392.8 MiB** |

> Compared against the ordered legacy-settings baseline (`0.851s`), defaults are **2.10× faster** (`0.406s`) and `c8` is **2.40× faster** (`0.355s`) with **30% lower peak heap** than `v1.4.0` while enforcing strict per-key ordering and ack-after-write durability.

<details>
<summary>Full tuning matrix</summary>

| Configuration (`prio` / `pool` / `conc` / `batch` / `inflight` / `cp`) | Runs | Time | Throughput | Speedup vs. ordered baseline | Peak Heap | Total Alloc |
|:---|:---:|:---:|:---:|:---:|:---:|:---:|
| `low` / `p1` / `c1` / `2048` / `2048` / `auto` | 3 | 0.824s | 38,330 /s | 1.03× | 113.1 MiB | 394.5 MiB |
| `low` / `p2` / `c4` / `2048` / `4096` / `auto` | 3 | 0.793s | 39,855 /s | 1.07× | 142.0 MiB | 388.1 MiB |
| `high` / `p1` / `c4` / `2048` / `4096` / `auto` | 3 | 0.508s | 62,139 /s | 1.67× | 199.9 MiB | 394.0 MiB |
| `high` / `p2` / `c2` / `2048` / `4096` / `auto` | 3 | 0.377s | 83,904 /s | 2.26× | 178.3 MiB | 392.9 MiB |
| `high` / `p2` / `c4` / `2048` / `4096` / `manual` | 3 | 0.381s | 82,849 /s | 2.23× | 171.7 MiB | 393.4 MiB |
| `high` / `p4` / `c4` / `2048` / `4096` / `auto` | 5 | 0.365s | 86,594 /s | 2.33× | 261.8 MiB | 392.1 MiB |
| `high` / `p2` / `c4` / `1000` / `4096` / `auto` | 3 | 0.392s | 80,619 /s | 2.17× | 189.8 MiB | 375.1 MiB |
| `high` / `p2` / `c4` / `4000` / `8192` / `auto` | 3 | 0.369s | 85,674 /s | 2.31× | 249.1 MiB | 419.1 MiB |
| `high` / `p4` / `c8` / `2048` / `8192` / `auto` | 5 | 0.425s | 74,308 /s | 2.00× | 248.0 MiB | 391.9 MiB |

</details>

## Concepts

General concept:

![general](docs/couchbase-dcp.png)

Merge at target bucket:

![merge-buckets](docs/couchbase-merge-buckets.png)

## Quick Start

```go
package main

import (
	dcpcouchbase "github.com/Trendyol/go-dcp-couchbase"
	"github.com/Trendyol/go-dcp-couchbase/couchbase"
)

func mapper(ctx couchbase.EventContext) []couchbase.CBActionDocument {
	if ctx.IsMutated {
		act := couchbase.NewSetAction(ctx.Key, ctx.Value)
		// Optional per-action override (otherwise uses collectionMapping or default scope/collection):
		// act.SetScopeName("shop").SetCollectionName("orders")
		return []couchbase.CBActionDocument{act}
	}
	if ctx.IsDeleted || ctx.IsExpired {
		return []couchbase.CBActionDocument{couchbase.NewDeleteAction(ctx.Key)}
	}
	return nil
}

func main() {
	c, err := dcpcouchbase.NewConnectorBuilder("config.yml").
		SetMapper(mapper). // omit to use DefaultMapper
		Build()
	if err != nil {
		panic(err)
	}
	defer c.Close()
	c.Start()
}
```

Examples: [Default Mapper](example/default-mapper/main.go) · [Simple](example/simple/main.go) · [Struct Config](example/struct-config/main.go) · [Custom Flags](example/custom-flags/main.go) · [MutateIn Primitives](example/custom-mapper-with-primitives/main.go) · [Custom Logger](example/simple-logger/main.go)

**Builder options:** `SetMapper` · `SetBatchMapper` · `SetSinkResponseHandler` · `SetClient` · `SetMetadata` / `SetMetadataFunc` · `SetLogger` · `SetMetricCollectors` (plus `connector.GetTargetClient()`).

> Pass `couchbase.NewRejectionLogSinkResponseHandler()` to `SetSinkResponseHandler` to persist failed KV operations into `couchbase.rejectionLog` (panics if the dead-letter write itself fails so the batch is never acknowledged). Custom handlers can also implement optional `SinkResponseHandlerInitializer` (`OnInit`) and `SinkResponseHandlerCloser` (`Close`); callbacks run sequentially after all in-flight KV tokens for the batch are released, so `ctx.Retry` never deadlocks.

## Supported Actions

`NewSetAction` · `NewDeleteAction` · `NewMutateInAction` · `NewMultiMutateInAction` · `NewMultiMutateInActionWithOps` · `NewDeletePathAction` · `NewArrayAppendAction` · `NewIncrementAction`

Benign KV statuses (`StatusKeyNotFound`, `StatusSubDocPathNotFound`, `StatusSubDocBadMulti`, `StatusSubDocMultiPathFailureDeleted`) are treated as ignored successes and tracked via `cbgo_couchbase_connector_write_ignored_total`.

## Configuration

### Parallel batch mapping

```yaml
dcp:
  batch:
    parallel:
      enabled: true
      workers: 0
```

Disabled by default. Zero selects GOMAXPROCS (up to 1024); one keeps sequential mapping.
`SetMapper` callbacks can overlap even for the same key. Use independent, concurrency-safe
mappers and return owned results. The connector passes results to the sink in input order
and retains the existing acknowledgment policy. Mapping buffers one batch of results;
measure CPU and memory before enabling it for lightweight workloads.
`SetBatchMapper` still receives one whole batch. Use `models.MapBatch(batch, 0, fn)` or
`batch.ForEachParallel(0, fn)` there to opt into the configured limit.

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration) for DCP settings. YAML files support `${ENV_VAR}` scalar expansion. Checkpointing uses `go-dcp`'s default `checkpoint.type: "auto"` (`checkpoint.interval: 60s`) gated on `batch.Ack()`; set `checkpoint.type: "manual"` to commit synchronously after every flushed batch. Unset `dcp.config.priority` defaults to `"high"`.

### Couchbase (`couchbase.*`)

| Key | Type | Default | Description |
|:---|:---|:---|:---|
| `hosts` | []string | *(required\*)* | Target Couchbase hosts (\*optional with `SetClient`; URL credentials redacted in logs). |
| `username` / `password` | string | | Target cluster credentials (`password` redacted in logs). |
| `bucketName` | string | *(required\*)* | Target Couchbase bucket (\*optional with `SetClient`). |
| `scopeName` / `collectionName` | string | `_default` / `_default` | Default target scope and collection. |
| `collectionMapping` | map[string]string | | Route `scope.collection` (highest precedence) or `collection` to target `collection` or `scope.collection`. |
| `batchSizeLimit` | int | `2048` | Max KV actions per flush (`1..1,000,000`). |
| `batchByteSizeLimit` | int / string | `10mb` | Max estimated bytes per batch (max `1 GiB`). |
| `batchTickerDuration` | duration | `1s` | Max wait before flushing a partial batch. |
| `concurrentRequest` | int | `4` | Max in-flight batch flushes (`1..256`; `1` = synchronous). |
| `writePoolSizePerNode` | int | `2` | Target KV connections per Couchbase node (`1..128`). |
| `maxInflightRequests` | int | `max(batchSizeLimit*2, 4096)` | Max concurrent in-flight KV ops across batches (`1..1,000,000`). |
| `requestTimeout` | duration | `1m` | Per-batch target KV request timeout. |
| `connectionTimeout` | duration | `1m` | Target cluster connection timeout. |
| `connectionBufferSize` | uint | `20971520` (20 MiB) | Target KV socket buffer size in bytes. |
| `secureConnection` / `rootCAPath` | bool / string | `false` / `""` | Enable TLS and optional PEM root CA path. |
| `rejectionLog.bucketName` | string | `""` | Dead-letter bucket (empty or equal to `bucketName` reuses the primary target client). |
| `rejectionLog.scopeName` / `collectionName` | string | `_default` / `_default` | Dead-letter scope and collection. |
| `rejectionLog.keyPrefix` | string | `reject::` | Prefix for dead-letter document keys (truncated to 250 bytes with SHA-256 suffix). |
| `rejectionLog.expiry` | uint32 | `0` | Optional TTL in seconds for dead-letter documents. |
| `rejectionLog.includeSource` | bool | `false` | Embed action payload (UTF-8 or base64, capped at 512 KiB) in dead-letter records. |

## Metrics

All `go-dcp` metrics ([reference](https://github.com/Trendyol/go-dcp#exposed-metrics)) and `prometheus.DefaultGatherer` are exposed automatically on `/metrics` alongside 21 Couchbase-sink metrics (`cbgo_couchbase_connector_*`):

<details>
<summary>Show all 21 connector metrics</summary>

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `cbgo_couchbase_connector_latency_ms_current` | Gauge | — | Latest event-to-completion latency (ms). |
| `cbgo_couchbase_connector_latency_seconds` | Histogram | — | End-to-end event-to-completion latency (s). |
| `cbgo_couchbase_connector_mapper_latency_ms_current` | Gauge | — | Latest mapper execution duration (ms). |
| `cbgo_couchbase_connector_mapper_duration_seconds` | Histogram | — | Micro-batch mapper execution duration (s). |
| `cbgo_couchbase_connector_bulk_request_process_latency_ms_current` | Gauge | — | Latest target batch flush duration (ms). |
| `cbgo_couchbase_connector_bulk_request_duration_seconds` | Histogram | — | Target batch flush duration (s). |
| `cbgo_couchbase_connector_bulk_request_size_current` | Gauge | — | KV actions in the latest target batch flush. |
| `cbgo_couchbase_connector_bulk_request_byte_size_current` | Gauge | — | Estimated payload bytes in the latest target batch flush. |
| `cbgo_couchbase_connector_batch_in_flight_current` | Gauge | — | Current target batch flushes in flight. |
| `cbgo_couchbase_connector_ops_in_flight_current` | Gauge | — | Current active target KV operations in flight. |
| `cbgo_couchbase_connector_pipeline_pending_acks_current` | Gauge | — | Current FIFO offset ack queue depth in the pipeline. |
| `cbgo_couchbase_connector_last_flush_timestamp_seconds` | Gauge | — | Unix timestamp of most recent successful batch flush. |
| `cbgo_couchbase_connector_bulk_request_total` | Counter | `result` | Completed target batch flushes (`success`, `error`). |
| `cbgo_couchbase_connector_batch_flush_total` | Counter | `reason` | Flushes by trigger (`size`, `bytes`, `batch_end`, `ticker`, `shutdown`). |
| `cbgo_couchbase_connector_write_error_total` | Counter | `reason` | Failed KV ops (`timeout`, `temp_fail`, `cas_mismatch`, `doc_too_big`, `subdoc`, `auth`, `canceled`, `other`). |
| `cbgo_couchbase_connector_write_ignored_total` | Counter | `reason` | Ignored benign KV errors (`key_not_found`, `subdoc_path_not_found`, `subdoc_bad_multi`, `subdoc_multi_deleted`). |
| `cbgo_couchbase_connector_event_skipped_total` | Counter | — | Events discarded by mapper or with unknown kind. |
| `cbgo_couchbase_connector_pipeline_slot_wait_total` | Counter | — | Pipeline waits for a free in-flight flush slot. |
| `cbgo_couchbase_connector_pipeline_key_conflict_wait_total` | Counter | — | Pipeline waits on an ordering key conflict. |
| `cbgo_couchbase_connector_rejection_log_total` | Counter | `result` | Dead-letter documents processed (`success`, `error`). |
| `cbgo_couchbase_connector_action_total` | Counter | `result`, `action_type`, `collection` | Processed KV actions (max 1000 label combinations, `__other__` overflow). |

</details>

## Development

```bash
make test              # Unit tests with -race
make lint              # golangci-lint v2.15.0 (root + test/integration)
make build-examples    # Build example modules
make compose           # Start Couchbase 8.0.4
make test-integration  # Live E2E tests with -race
make compose-down      # Stop and remove containers/volumes
```

## Security · Contributing · License

See [SECURITY.md](SECURITY.md) and [CONTRIBUTING.md](CONTRIBUTING.md). Released under the [MIT License](LICENSE).
