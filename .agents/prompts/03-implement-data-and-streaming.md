# Phase 3 Prompt — Implement Event Streaming, Polyglot Sinks & Partitioned Batch Engine

```markdown
Act as `data-streaming-specialist` and `java-microservice-engineer`, and activate the `implement-caching-messaging` skill.

Task: Implement the asynchronous event streaming, CQRS read plane, and high-speed batch processing services:
1. `services/ariel-stream-processor` (`:8084`):
   - Consumes from Apache Kafka (`ariel.transactions.validated`), windows micro-batches via Java 25 `Stream.gather(Gatherers.windowFixed(100))`, and fans out parallel writes via `StructuredTaskScope.open(...)` to:
     - **ScyllaDB** (`ScyllaCqlTelemetrySinkClient` — partition-grouped `UNLOGGED BATCH` CQL by `(tenant_id, bucket_day)`).
     - **ClickHouse** (`ClickHouseHttpSinkClient` — HTTP `JSONEachRow` NDJSON into `MergeTree`).
     - **Redis Pub/Sub** (`ariel:cache:invalidation` L1 eviction broadcast).
   - Quarantines malformed poison-pill payloads into `ariel.dlq`.
2. `services/ariel-query-service` (`:8085`):
   - CQRS read endpoints (`/summary` and `/telemetry`) querying parameterized ClickHouse `{tenantId:String}` OLAP aggregations (`ClickHouseOlapQueryClient`) and ScyllaDB partitions (`ScyllaTelemetryQueryClient`), fronted by `TwoTierNearCache` with automatic offline fallback.
3. `services/ariel-batch-processor` (`:8086`):
   - Spring Batch 6.0.6 jobs running across Java 25 Virtual Thread partitions (`BucketRangePartitioner`), $O(1)$ Keyset Seek pagination (`KeysetStagingItemReader` with `ExecutionContext` checkpoints), `PROPAGATION_REQUIRES_NEW` dead-letter quarantine (`BatchDeadLetterSkipListener` -> `ariel.batch.dlq`), and parallel `StructuredTaskScope` EOD tenant settlement reconciliation.
```
