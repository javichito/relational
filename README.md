# Relational

A PostgreSQL-compatible relational database implemented in Node.js (`>=26.0.0`, native ES modules, minimal dependencies: `decimal.js`), backed by a durable, leveled LSM-tree storage engine.

## Key Features

### LSM-Tree Storage Engine
- **Leveled compaction (`L0`–`L6`)** with off-thread worker compaction (`compactionWorker.js`) and file-level format versioning.
- **Write-Ahead Log (WAL) & `UnifiedWal`** with leader/follower group commit, size/interval auto-checkpointing, and crash-safe `MANIFEST` persistence.
- **Data integrity & performance:** CRC32 checksums on data/index/bloom blocks, `zstd` (default) and `deflate` block compression, MurmurHash3 dynamic Bloom filters, LRU block cache, and a bounded open-file-descriptor (`FdCache`) pool.
- **WiscKey out-of-line `BlobFile` storage** for large values (`>= 4096` bytes by default) with garbage collection and compaction tombstone GC.
- **Backpressure & workload profiles:** Adaptive `WriteController` write-stall limits, optional I/O rate limiting, and `LSMOptions` presets (`default`, `bulkLoad`, `analytics`, `embedded`).

### Transactions & Concurrency
- **ACID transactions** with **MVCC Snapshot Isolation** and **Serializable Snapshot Isolation (`SsiManager`)**.
- **Row- and table-level locking** (`FOR UPDATE` / `FOR SHARE`, explicit table locks, `LockManager`) plus **advisory locks** (`pg_advisory_lock*`).
- **Savepoints** (`SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT`) and **transactional DDL** (`TransactionCatalogOverlay`).

### SQL & Cost-Based Query Processor
- **Full SQL pipeline:** Recursive-descent parser, semantic `Binder`, logical planner, cost-based `Optimizer`, and iterator/async physical execution operators.
- **Cost-based optimization:** Histograms, MCVs, and row counts via `ANALYZE`, dynamic-programming and greedy join ordering, predicate pushdown, sort/limit pushdown, and LRU physical `PlanCache` (`DISCARD PLANS`).
- **Scans & joins:** Primary key scans, secondary/covering (`INCLUDE`) / partial / expression / ordered (`ASC`/`DESC`, `NULLS FIRST`/`LAST`) index scans, Index-Only scans, `BitmapOr` scans, Hash Join, Merge Join, Nested Loop Join, and Hash Semi/Anti Joins.
- **Rich SQL surface:** CTEs (`WITH`), window functions (`OVER`), aggregate `FILTER`, `DISTINCT ON`, set operations (`UNION`/`INTERSECT`/`EXCEPT`), subqueries (`IN`, `EXISTS`, `ANY`/`ALL`), `INSERT ... ON CONFLICT`, `INSERT ... SELECT`, `RETURNING`, `COPY FROM STDIN / TO STDOUT`, `TRUNCATE TABLE`, full `ALTER TABLE`, views, sequences, enums, `LISTEN`/`NOTIFY`, `EXPLAIN`, `PREPARE`/`EXECUTE`, and external disk spill (`SpillUtils`).

### Data Types & Constraints
- **Types:** `SMALLINT`, `INTEGER`, `BIGINT`, `NUMERIC(p,s)`/`DECIMAL`, `REAL`, `DOUBLE PRECISION`, `TEXT`, `VARCHAR(n)`, `CHAR(n)`/`BPCHAR(n)`, `BOOLEAN`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL`, `UUID`, `JSON`/`JSONB`, `BYTEA`, typed `ARRAY`, and `ENUM`.
- **Constraints:** `PRIMARY KEY` (single and composite), `FOREIGN KEY`, `UNIQUE`, `CHECK`, `NOT NULL`, and `DEFAULT`.

### PostgreSQL Wire Protocol & Security
- **PgWire v3** supporting both Simple and Extended Query protocols, binary parameter/result codecs, streaming portals with socket backpressure, and PgBouncer compatibility.
- **Catalog & introspection:** `pg_catalog`, `information_schema`, `pg_stat_activity`, `pg_locks`, and `SHOW`/`DESCRIBE` introspection.
- **Security:** TLS/SSL (`PG_SSL_MODE`), `SCRAM-SHA-256` / `MD5` / `trust` / `auto` authentication, brute-force auth rate limiting, and role-based access control (`GRANT`/`REVOKE`).

### High Availability, Backup & Observability
- **Streaming WAL replication:** Primary/standby roles, `SYNCHRONOUS_COMMIT` modes (`off`, `local`, `remote_write`, `on`, `remote_apply`), persistent replication slots, `ReplicationLog` rotation, standby replay/promotion, and `BASE_BACKUP`.
- **Backup & PITR:** Hot online backups (`relational-backup`), verification, WAL archiving (`WAL_ARCHIVE_DIR`), and point-in-time recovery (`relational-restore`).
- **Operations:** Structured JSON/text logging with slow-query logging (`LOG_MIN_DURATION_STATEMENT`), `SIGHUP` / `pg_reload_conf()` dynamic config reload, graceful `SIGTERM`/`SIGINT` drain, and an optional HTTP admin server exposing `/healthz`, `/readyz`, and Prometheus `/metrics`.

## Architecture

```
relational/
├── index.js                 # Server entrypoint (PgWire, HTTP admin, optional legacy TCP, signals)
├── parser/                  # SQL lexer and recursive-descent parser
├── query-processor/         # Semantic binder, logical planner, cost-based optimizer, physical operators
├── execution-engine/        # DatabaseManager, PlanExecutor, MVCC/SSI/locks, RBAC, expression evaluator
├── catalog/                 # Catalog, descriptors, statistics, system & virtual pg_catalog tables, MANIFEST
├── storage/
│   ├── lsm/                 # Leveled LSM-tree, WAL/UnifiedWal, SSTables, BlobFile, caches, BackupManager
│   └── replication/         # Streaming WAL replication manager, log, receiver, and applier
├── networking/
│   ├── pgwire/              # PostgreSQL v3 wire protocol server, auth, TLS, binary codecs, replication
│   └── http/                # AdminServer (/healthz, /readyz, /metrics)
├── bin/                     # CLI utilities (backup.js, restore.js)
├── utils/                   # Config, locking, logging, metrics, and env/ (RealEnv + SimEnv for DST)
├── docs/                    # Detailed specs for DataTypes, Constraints, Indexes, and Statistics
└── tests/                   # Jest unit/integration suites, sqllogictest (.slt), and DST (tests/dst/)
```

## Quick Start

### Prerequisites
- **Node.js `>=26.0.0`**

### Install & Run

```bash
npm install

# Start the PgWire server (127.0.0.1:5432 by default)
node index.js
```

Connect using `psql` or any PostgreSQL driver:

```bash
psql -h 127.0.0.1 -p 5432 -U postgres -d relational
```

## Configuration

All server settings are configured via environment variables:

### Core & Networking

| Variable | Default | Description |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Server bind address |
| `PG_WIRE_PORT` | `5432` | PostgreSQL wire protocol (PgWire) port |
| `DATA_DIR` | `./data` | Root directory for databases, WALs, SSTables, and manifests |
| `SOCKET_TIMEOUT_MS` | `0` | Idle client socket timeout in ms (`0` disables) |
| `PG_MAX_CONNECTIONS` | `100` | Global PgWire connection cap (`0` disables; reloadable via `SIGHUP`) |
| `PG_MAX_RECV_BUFFER_BYTES` | `67108864` (64 MB) | Max per-connection receive buffer in bytes (`0` disables, min `1024`) |
| `PG_HANDSHAKE_TIMEOUT_MS` | `30000` | Startup/auth handshake timeout in ms (`0` disables) |
| `SHUTDOWN_GRACE_MS` / `PG_SHUTDOWN_GRACE_MS` | `10000` | Graceful connection drain timeout on shutdown in ms |
| `ENABLE_LEGACY_TCP` | `false` | Set to `true` (or `NODE_ENV=development`) to enable the unauthenticated legacy TCP JSON server |
| `PORT` | `3003` | Legacy TCP JSON server port (active only when legacy TCP is enabled) |

### Authentication & TLS

| Variable | Default | Description |
| --- | --- | --- |
| `PG_AUTH_METHOD` | `auto` (`md5` if `PG_USER`+`PG_PASSWORD` set; `scram-sha-256` in production) | Auth method: `trust`, `md5`, `scram-sha-256`, or `auto` |
| `PG_USER` | *(unset)* | Static PgWire username |
| `PG_PASSWORD` | *(unset)* | Static PgWire password |
| `PG_AUTH_MAX_FAILURES` | `10` | Failed auth attempts before rate limiting (`0` disables) |
| `PG_AUTH_WINDOW_MS` | `60000` | Auth rate-limit window in ms |
| `PG_SSL_MODE` | *(unset)* | TLS mode: `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full` |
| `PG_SSL_CERT` | *(unset)* | Path to server TLS certificate (reloadable via `SIGHUP`) |
| `PG_SSL_KEY` | *(unset)* | Path to server TLS private key (reloadable via `SIGHUP`) |
| `PG_SSL_CA` | *(unset)* | Path to CA certificate (required for `verify-ca` / `verify-full`) |

### Storage, WAL & Query Cache

| Variable | Default | Description |
| --- | --- | --- |
| `WAL_CHECKPOINT_BYTES` | `16777216` (16 MB) | WAL size threshold triggering auto-checkpoint (`0` disables) |
| `WAL_CHECKPOINT_INTERVAL_MS` | `300000` (5 min) | Periodic auto-checkpoint interval in ms (`0` disables) |
| `WAL_GROUP_COMMIT_DELAY_MS` | `0` | Group-commit batching delay in ms (`0`–`1000`) |
| `WAL_GROUP_COMMIT_MAX_BATCH` | `64` | Max commits per WAL group-commit batch (`1`–`4096`) |
| `WAL_ARCHIVE_DIR` | *(unset)* | Directory for archived WAL segments (enables PITR) |
| `WAL_ARCHIVE_COMMAND` | *(unset)* | Optional shell command executed on WAL archive (requires `WAL_ARCHIVE_DIR`) |
| `WAL_ARCHIVE_TIMEOUT_MS` | `60000` (1 min) | Max interval in ms before periodic WAL segment archival runs when `WAL_ARCHIVE_DIR` is set (`0` disables) |
| `BLOCK_CACHE_BYTES` | `67108864` (64 MB) | Shared LRU SSTable block cache budget (`0` disables) |
| `MAX_OPEN_FILES` | `256` | Bounded LRU open SSTable/BlobFile descriptor limit (`0` disables) |
| `SSTABLE_COMPRESSION` | `zstd` | Block compression algorithm: `none`, `deflate`, or `zstd` |
| `SSTABLE_COMPRESSION_LEVEL` | `3` (`zstd`) / `1` (`deflate`) | Compression level (`1`–`22` for `zstd`, `1`–`9` for `deflate`) |
| `SSTABLE_MIN_COMPRESSION_RATIO` | `0.9` | Max compressed/raw ratio before storing block uncompressed |
| `TOMBSTONE_RETENTION_MS` | `0` | Retention window in ms before compaction drops tombstones |
| `PLAN_CACHE_MAX_SIZE` | `1000` | Max cached physical query plans (`0` disables) |
| `LSM_MAX_MEMTABLE_COUNT` | `4` | Max queued immutable memtables before write stall |
| `LSM_L0_SLOWDOWN_TRIGGER` | `8` | L0 file count triggering write throttling |
| `LSM_L0_STOP_TRIGGER` | `12` | L0 file count triggering hard write stall |
| `LSM_SOFT_PENDING_COMPACTION_BYTES` | `67108864` (64 MB) | Pending compaction bytes triggering write slowdown |
| `LSM_HARD_PENDING_COMPACTION_BYTES` | `268435456` (256 MB) | Pending compaction bytes triggering hard write stall |
| `LSM_RATE_LIMIT_BYTES_PER_SEC` | `0` | Optional compaction/flush I/O rate limit in bytes/sec (`0` disables) |

### Replication

| Variable | Default | Description |
| --- | --- | --- |
| `REPL_ROLE` | *(unset)* | Replication role: `primary` or `standby` |
| `PRIMARY_HOST` | *(unset)* | Primary host for standby streaming replication |
| `PRIMARY_PORT` | `5432` | Primary PgWire port |
| `PRIMARY_USER` | `postgres` | Replication username |
| `PRIMARY_PASSWORD` | `""` | Replication password |
| `REPL_APP_NAME` | `standby` | Standby application name |
| `REPL_SLOT_NAME` | *(unset)* | Persistent replication slot name |
| `REPL_CREATE_SLOT` | `false` | Set to `true` to auto-create the slot on connect |
| `PRIMARY_SSL_MODE` / `PRIMARY_SSL_CA` / `PRIMARY_SSL_CERT` / `PRIMARY_SSL_KEY` / `PRIMARY_SSL_SERVERNAME` | *(unset)* | Optional TLS client configuration for standby-to-primary connections |
| `SYNCHRONOUS_COMMIT` | `on` | `off`, `local`, `remote_write`, `on`, or `remote_apply` |
| `SYNCHRONOUS_STANDBY_NAMES` | *(unset)* | Comma-separated synchronous standby names |
| `REPL_SYNC_TIMEOUT_MS` | `30000` | Timeout in ms waiting for synchronous standby acks |
| `REPL_SEGMENT_BYTES` | `16777216` (16 MB) | Replication log segment size in bytes |
| `WAL_KEEP_SIZE` | `67108864` (64 MB) | Retained replication log bytes |
| `MAX_REPL_LOG_BYTES` | `0` | Hard cap on replication log size in bytes (`0` disables) |

### Logging & Observability

| Variable | Default | Description |
| --- | --- | --- |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`, or `silent` (reloadable via `SIGHUP`) |
| `LOG_FORMAT` | `text` (`json` in production) | `text` or `json` (reloadable via `SIGHUP`) |
| `LOG_MIN_DURATION_STATEMENT` | `-1` | Log statements slower than N ms (`-1` disables, `0` logs all; reloadable) |
| `METRICS_PORT` / `HEALTH_PORT` | *(unset)* | Port for the HTTP admin server (`/healthz`, `/readyz`, `/metrics`) |
| `METRICS_HOST` / `HEALTH_HOST` | `127.0.0.1` | Bind address for the HTTP admin server |

## Backup, Restore & PITR

Use the bundled CLI tools (`bin/backup.js` / `relational-backup` and `bin/restore.js` / `relational-restore`):

```bash
# Create a cluster backup (or pass --database <name> for a single database)
node bin/backup.js --data-dir ./data --target ./backups/snap1

# Verify backup integrity
node bin/backup.js --verify ./backups/snap1

# Restore a backup (optionally replaying archived WAL up to a target txId or timestamp)
node bin/restore.js \
  --backup ./backups/snap1 \
  --target ./data-restored \
  --wal-archive-dir ./wal-archive \
  --target-time 2026-01-01T12:00:00Z
```

## Testing

### Linter

```bash
npm run lint
```

### Unit & Integration Tests (Jest)

Integration suites bind local server ports (`3003` / `24443`) and use `./data`, so clear `data/` before running:

```bash
rm -rf data && mkdir -p data && npm run tests

# Run a single test file
npm run tests -- tests/<suite>.test.js
```

### End-to-End SQL Tests (`sqllogictest`)

Requires [`sqllogictest-rs`](https://github.com/risinglightdb/sqllogictest-rs) (`sqllogictest`) on `PATH`. `./run-tests` spawns isolated temporary server instances automatically:

```bash
# Run the full sqllogictest suite (4 parallel workers)
./run-tests
# or
npm run slt

# Run a single .slt file
./run-tests tests/sqllogictest/smoke.slt
```

### Deterministic Simulation Tests (DST)

FoundationDB/TigerBeetle-style fault-injection simulation across storage/LSM, SQL ACID, replication, and PITR:

```bash
# Run all DST scenarios
npm run dst

# Run the regression seed corpus
npm run dst -- --regression

# Verify bit-exact determinism
npm run dst -- --verify-determinism --seeds=3 --steps=120
```

## Further Documentation

- [Data Types](docs/DataTypes.md)
- [Constraints](docs/Constraints.md)
- [Secondary Indexes](docs/Indexes.md)
- [Table Statistics](docs/Statistics.md)

## License

[MIT](LICENSE)
