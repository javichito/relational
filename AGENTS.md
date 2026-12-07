# AGENTS.md

Guidance for AI coding agents working in `relational`.

## Overview

`relational` is a PostgreSQL-compatible relational database implemented in Node.js (`>=26.0.0`, native ES modules with `"type": "module"` and minimal runtime dependencies: `decimal.js`).

## Repository Layout

- `index.js` — Server entrypoint: PgWire v3 server (default port `5432`), optional HTTP observability server (`METRICS_PORT`/`HEALTH_PORT`), opt-in legacy TCP JSON server (`PORT=3003`, disabled unless `ENABLE_LEGACY_TCP=true` or `NODE_ENV=development`), `SIGHUP` config reload, and graceful `SIGTERM`/`SIGINT` drain
- `parser/` — SQL lexer (`lexer.js`, `token.js`) and recursive-descent parser (`parser.js`)
- `query-processor/` — Semantic `binder/`, `planner/` (logical plans), cost-based `optimizer/` (histograms, MCVs, DP/greedy join ordering, predicate pushdown, `PlanCache`), and `physical-plan/` operators (scans, Hash/Merge/Nested Loop/Semi/Anti joins, window functions, CTEs, disk spill)
- `execution-engine/` — DDL/DML/query execution, `DatabaseManager` (multi-database, default `relational`), `PlanExecutor`, `TransactionManager`, `TransactionCatalogOverlay` (transactional DDL), `LockManager`, `SsiManager` (SSI), `AccessControl` (RBAC), `GucRegistry`, `SessionRegistry`, `QueryCancellation`, `commitMutex`
- `catalog/` — `Catalog`, `SchemaDescriptor`, `TableDescriptor`, `IndexDescriptor`, `ViewDescriptor`, `ConstraintDescriptor`, `Statistics`, `SystemTables`, `VirtualSystemTables` (`pg_catalog`, `information_schema`, `pg_stat_*`, `pg_locks`), and crash-safe `MANIFEST` persistence
- `storage/lsm/` — Leveled LSM-tree (`LSMTree`, `LSMOptions`, `MemTable`/`SkipList`, `SSTable`/`SSTableBuilder`, `Wal`, `UnifiedWal`, `WalArchive`, `VersionSet`, `Compaction` + `compactionWorker`, `BlobFile` WiscKey blobs, `BlockCache`, `FdCache`, `BlockCompression`, `BloomFilter`, `WriteController`, `BackupManager`, `FormatVersion`, `IndexManager`, `SecondaryIndex`, `keyUtils`, `mvccUtils`)
- `storage/replication/` — Streaming WAL replication (`ReplicationManager`, `ReplicationLog`, `WalReceiver`, `ReplicaApplier`, `lsn`)
- `networking/pgwire/` — PostgreSQL v3 wire protocol (`PgWireServer`, `ProtocolHandler`, `MessageBuilder`, `QueryProxy`, `IntrospectionHandler`, `Authenticator`, `AuthRateLimiter`, `BinaryParamReader`/`BinaryResultWriter`, `PgTypeOids`, `ReplicationHandler`)
- `networking/http/` — `AdminServer` (`/healthz`, `/readyz`, Prometheus `/metrics`)
- `bin/` — CLI tools (`backup.js` / `relational-backup`, `restore.js` / `relational-restore`)
- `utils/` — Shared utilities (`config.js`, `Mutex`, `ManifestIo`, `DataDirLock`, `Logger`, `MetricsRegistry`, `constants.js`, `version.js`) and `utils/env/` (`RealEnv`/`SimEnv`/`SimFS`/`SimNet`/`SimRng`/`SimScheduler` for deterministic simulation)
- `tests/` — Jest suites (`tests/*.test.js`), SQL Logic Tests (`tests/sqllogictest/*.slt`), and Deterministic Simulation Tests (`tests/dst/`)

## Commands

- **Lint:** `npm run lint` (`eslint .`)
- **Full Jest test suite:** Clear `data/` before running so tests start from a clean slate:
  ```bash
  rm -rf data && mkdir -p data && npm run tests
  ```
- **Single Jest test file:**
  ```bash
  npm run tests -- tests/<suite>.test.js
  ```
- **SQL Logic Tests (`sqllogictest`):** Requires `sqllogictest` (`sqllogictest-rs`) on `PATH`. `./run-tests` spawns isolated temporary server instances on ephemeral ports (and uses 4 parallel workers for full suite runs):
  ```bash
  # Run all .slt files
  ./run-tests
  # or via npm
  npm run slt

  # Run a single .slt file
  ./run-tests tests/sqllogictest/<suite>.slt
  ```
- **Deterministic Simulation Tests (`dst`):** Run fault-injected simulations without external tools:
  ```bash
  # Run all scenarios
  npm run dst

  # Run the regression seed corpus
  npm run dst -- --regression

  # Verify bit-exact determinism across repeated runs
  npm run dst -- --verify-determinism --seeds=3 --steps=120

  # Reproduce a specific scenario and seed
  npm run dst -- --scenario=<storage_lsm|sql_acid|replication|pitr> --seed=<hex>
  ```
- **Port note:** Integration suites (`pgwire.test.js`, `transactions.test.js`, `persistence.test.js`, `checkpoint.test.js`, `scalability.test.js`, `statistics.test.js`) spawn a server on ports `3003` / `24443`. Ensure no stale `node` process is bound to `3003` before running them.

## Engineering Standards & Invariants

1. **ACID & Concurrency:** Never break atomicity, consistency, isolation, or durability. Multi-LSM writes must go through `UnifiedWal`, concurrent commits/DDL must coordinate via `commitMutex`, multi-step/transactional DDL must use `TransactionCatalogOverlay` and pending `MANIFEST` markers for crash recovery, and transaction isolation must preserve MVCC Snapshot Isolation, SSI (`SsiManager`), and row/table locking (`LockManager`).
2. **Determinism (DST):** Code in `storage/`, `execution-engine/`, and `networking/` exercised by DST must use the injected `env` (`utils/env/`: `RealEnv`/`SimEnv`) for filesystem, clock, RNG, and network I/O rather than bypassing it with raw `Date.now()`, `Math.random()`, or `node:fs`, keeping `npm run dst -- --verify-determinism` green.
3. **Schema & Multi-DB Namespacing:** Databases are isolated via `DatabaseManager` (default `relational`). Tables and indexes are schema-namespaced (default `public`), primary LSM keys follow `row:{schema}.{table}:{encodedPk}`, secondary index directories follow `data/indexes/{schema}.{index}/`, and `rel_*` schema prefixes are reserved for system use.
4. **Security & Wire Compatibility:** Enforce RBAC (`AccessControl`) on new SQL, catalog, and introspection paths, and surface accurate PostgreSQL `SQLSTATE` error codes.
5. **Code Style & Documentation:** Every exported JavaScript function must have a JSDoc comment. Comments must explain *why*, not *what*. No `TODO`s or partial implementations. Respect ESLint rules (`eslint.config.js`: `ecmaVersion: 2022`, `no-unused-vars` with `_` ignore, `eqeqeq`, `curly: multi-line`, `no-var`, `prefer-const`, and avoid `no-await-in-loop` outside `tests/`).
6. **Testing Division (`sqllogictest` vs. Jest vs. DST):**
   - **SQL Logic Tests (`tests/sqllogictest/*.slt`):** Mandatory for any new or modified SQL syntax, DDL/DML, expressions/functions, types, optimizer plans (`EXPLAIN`), or introspection commands expressible as SQL input → rows/ok/error output.
   - **Jest (`tests/*.test.js`):** Reserve for behaviors `.slt` cannot express: on-disk storage/`MANIFEST` crash recovery, multi-client concurrency/OCC/SSI conflicts, raw PgWire wire framing/handshake/`SQLSTATE` codes, HTTP admin endpoints, and white-box unit tests of internal data structures.
   - **Deterministic Simulation Tests (`tests/dst/`):** Use for randomized fault-injection invariants across storage/LSM, SQL ACID, replication, and PITR; add any failing seed to `tests/dst/regression_seeds.json`.
