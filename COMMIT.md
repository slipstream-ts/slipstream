# Commit & Architecture Changelog (`electric-ts`)

This document records the architecture, upstream parity features, protocol edge cases, and production-hardening changes implemented in `electric-ts` (zero external runtime dependencies, native Node.js 24+ & Bun).

---

## Commit `3261b65` — Production Hardening: TLS, Snapshot Worker Pool, Zero-Copy JSON Chunks, Fault Isolation & Docker

Closes the operational and runtime gaps between a single-threaded Node.js process and Elixir/BEAM (`Electric.StackSupervisor`) for production cloud deployments.

### 1. Cloud PostgreSQL TLS Negotiation (`src/pg/wire.ts`)
- **Problem**: Managed cloud Postgres providers (Neon, Supabase, AWS RDS, Railway, Render) require TLS via PostgreSQL's wire-level `SSLRequest` upgrade before `StartupMessage`.
- **Changes**:
  - Added `PgSslMode` (`disable | allow | prefer | require | no-verify | verify-ca | verify-full`) and URL query parsing (`?sslmode=...` and `?ssl=true`) in `parsePostgresUrl`.
  - Implemented `negotiatePostgresTls()` sending PostgreSQL's 8-byte `SSLRequest` packet (`00 00 00 08 04 d2 16 2f`) prior to `StartupMessage`:
    - On `'S'` (`0x53`): upgrades the underlying TCP socket in-place via `node:tls` (`tls.connect`) with SNI (`servername`), enforcing certificate verification on `verify-ca` / `verify-full` and encryption-without-CA-pinning on `require` / `no-verify` (matching `pg` / libpq cloud defaults), and resuming the underlying stream cleanly on Node 24.
    - On `'N'` (`0x4e`): falls back to plaintext when `sslmode` is `prefer` or `allow`, and rejects immediately when `sslmode` is `require` or `verify-*`.

### 2. Non-Blocking Portal Batch Snapshots & `node:worker_threads` Pool (`src/pg/wire.ts`, `src/pg/snapshot-worker.ts`, `src/engine/shape-instance.ts`, `src/engine/shape-manager.ts`, `src/http/server.ts`)
- **Problem**: Querying, normalizing, and materializing a large initial `REPEATABLE READ` table snapshot on the main Node event loop can stall live WAL ingestion and SSE / long-poll latency.
- **Changes**:
  - **`PostgresWireClient.queryPortalBatches(sql, params, batchSize, onBatch)`**: Uses PostgreSQL Extended Query portal suspension (`Execute("", maxRows)` + `Flush ('H')`), looping on `PortalSuspended ('s')` in bounded batches (default `2,000` rows) until `CommandComplete ('C')` + `Sync ('S')` -> `ReadyForQuery ('Z')`.
  - **`WorkerSnapshotProvider` (`src/pg/snapshot-worker.ts`)**: Lazy `node:worker_threads` pool (sized up to `min(4, os.availableParallelism())`, `.unref()`'d when idle and terminated cleanly on `server.stop()`) that executes `queryTableSnapshotStream`, `querySubsetSnapshot`, `queryRows`, and `pg_class` catalog queries off the main thread, streaming normalized row batches over IPC.
  - **Streaming Snapshot Seeding (`ShapeInstance`)**: Added `beginSnapshotStream`, `appendSnapshotRowsBatch`, and `finalizeSnapshotStream` so incoming batches write directly to `ShapeLogStore` without buffering full tables in V8 memory.

### 3. Zero-Copy Pre-Serialized JSON Chunk Streaming (`src/storage/interface.ts`, `src/storage/memory.ts`, `src/storage/sqlite.ts`, `src/http/handler.ts`)
- **Problem**: Serving cached shape chunks previously parsed `message_json` rows out of SQLite (`JSON.parse`) and re-serialized the entire array (`JSON.stringify`) on every HTTP request, creating avoidable V8 heap churn when dozens of clients paginate the same shape.
- **Changes**:
  - Added `StoredLogEntry.rawJson` caching in `MemoryShapeLogStore` (`serializeStoredEntryJson`, invalidated automatically when log compaction merges entries or sets `headers.last`).
  - Added `readChunkRaw(handle, afterOffset, limit)` to `MemoryShapeLogStore`, `SqliteShapeLogStore` (which reads `message_json` strings directly from SQLite with zero `JSON.parse`), and `ShapeInstance`.
  - Updated `src/http/handler.ts` (`GET /v1/shape`, `live=true` long-poll, and `live_sse=true` SSE) via `buildRawJsonArrayResponse` to write pre-serialized UTF-8 JSON slices directly to the HTTP response (streaming `ReadableStream<Uint8Array>` slices for chunks > 512 messages).

### 4. Per-Shape Fault Isolation & Production Container (`src/engine/shape-manager.ts`, `Dockerfile`, `.dockerignore`)
- **Problem**: In Elixir, a bug or corrupt state in one shape consumer process crashes only that GenServer rather than the WAL replication client. In single-process Node, an uncaught per-shape exception inside `applyTransaction` would interrupt the replication loop.
- **Changes**:
  - Added `isolateShapeError` (`try / catch` isolation boundaries around per-shape `applyChanges`, auto-compaction, `flushDependencyProjections`, and subquery move-in/move-out listeners) plus an optional `onShapeError(handle, error)` hook. Any fault in one shape transitions **only** that shape to `409 must-refetch` with a fresh replacement handle while sibling shapes and the WAL stream continue uninterrupted.
  - Added `Dockerfile` (`FROM node:24-slim`, non-root `node` user, `VOLUME ["/data"]`, `/v1/health` `HEALTHCHECK`) and `.dockerignore` for single-replica stateful deployments on Railway / Fly.io.
  - Added `test/production-hardening.test.ts` covering TLS `SSLRequest` negotiation, `readChunkRaw` parity across Memory & SQLite (pre- and post-compaction), per-shape fault isolation, live PostgreSQL portal suspension, and `WorkerSnapshotProvider`.

---

## Commit `3e37e5c` — Full Upstream ElectricSQL v1 Sync-Service Feature Parity

Implements the complete ElectricSQL v1 sync engine and protocol surface verified against the unmodified upstream `@electric-sql/client` v1.5.28 Vitest suite (**20 / 20 test files, 699 / 699 tests passing**) and live PostgreSQL 17 logical replication.

### Core Subsystems
- **PostgreSQL v3 Wire Client & `pgoutput` Replication (`src/pg/wire.ts`, `src/pg/pgoutput.ts`, `src/pg/ingestor.ts`, `src/pg/oids.ts`)**:
  - Direct TCP wire client supporting `Trust`, `CleartextPassword`, `MD5Password`, and `SCRAM-SHA-256` authentication, Simple & Extended Query pipelining, `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput NOEXPORT_SNAPSHOT`, and `START_REPLICATION` (`CopyBoth`) with `StandbyStatusUpdate` LSN heartbeats.
  - Complete binary `pgoutput` decoder/encoder (`Begin`, `Commit`, `Origin`, `Relation`, `Type`, `Insert`, `Update`, `Delete`, `Truncate`, `Message`), unchanged `TOAST` reconstruction, and DDL schema-change detection.
- **Automatic `PublicationManager` (`src/pg/publication-manager.ts`)**:
  - Reference-counted table registration (`ALTER PUBLICATION ... ADD/DROP TABLE`), `LOCK TABLE ... IN SHARE MODE` before `REPLICA IDENTITY FULL` upgrades to eliminate WAL visibility gaps, partition child registration, and structured `DbConfigurationError` reporting for unprivileged database roles.
- **64-bit XID Snapshot Visibility & Byte-Size Chunking (`src/pg/xid.ts`, `src/engine/log-chunker.ts`)**:
  - Captures `pg_current_snapshot()` (`xmin`, `xmax`, `xip_list`) alongside `pg_current_wal_lsn()`, emits `snapshot-end` control messages, deduplicates already-visible vs. in-flight parallel transactions with 32-bit wraparound-safe XID comparison, and splits shape logs at configurable byte-size checkpoints (`ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD`).
- **SQL `WHERE` Compiler, Structured Subset Snapshots, Partitioned Tables & Multi-Level Subqueries (`src/where/`, `src/engine/`)**:
  - 3-valued PostgreSQL expression evaluator (`AND`, `OR`, `NOT`, `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `IN`, `BETWEEN`, `LIKE` / `ILIKE`, `= ANY($1)`, `@>`, `<@`, `&&`, `::` casts, `ARRAY[...]`, `COALESCE`, `GREATEST`, `LEAST`, `NULLIF`, `CONCAT`, `LOWER`, `UPPER`) + O(1) conjunctive equality router.
  - On-demand structured subset snapshots via `GET` (`subset__*`) and `POST /v1/shape` (`where_expr`, `order_by_expr`, `params`, `limit`, `offset`) returning `{ metadata, data }` with `electric-snapshot: true`.
  - Bidirectional partitioned table routing (`PartitionRegistry`) including dynamically attached child partitions discovered via live `pgoutput` `Relation` frames.
  - Multi-level `IN (SELECT ...)` and `NOT IN (SELECT ...)` dependency graphs (`subquery-tags.ts`) with DNF `active_conditions`, MD5 value-hashed `tags` / `removed_tags`, live move-in queries, and `event: "move-out"` pattern messages.
- **Key Upstream Protocol Invariants Preserved**:
  - Canonical row keys use `"schema"."table"/"pk1"/"pk2"` (`src/engine/key.ts`).
  - `offset=-1` responses never set `electric-up-to-date`, and `snapshot-end` uses `Math.max(0, opIdx - 1)` so 0-row and 1-row snapshots align at `0_0`.
  - SSE streams (`live_sse=true`) emit `: keep-alive` comments only on idle heartbeat intervals (never eagerly on stream open) and advance `global_last_seen_lsn` monotonic to multi-op transactions.

---

## Verification Summary

| Suite | Result |
| :--- | :--- |
| TypeScript (`tsc --noEmit` strict mode) | **0 errors** |
| `electric-ts` unit, wire, stress, hardening & live PG 17 (`node --test`) | **59 / 59 passing** |
| `electric-ts` unit, wire, stress, hardening & live PG 17 (`bun test`) | **59 / 59 passing** |
| Upstream `@electric-sql/client` v1.5.28 Vitest suite (live PG 17) | **20 / 20 files, 699 / 699 passing (100%)** |
