# AGENTS.md

Guidance for AI coding agents working in `relational`.

## Overview

`relational` is a PostgreSQL-compatible relational database implemented in Node.js (`>=24.11.1`, native ES modules with `"type": "module"`).

## Repository Layout

- `index.js` — Server entrypoint (TCP JSON server on port `3003`, PgWire server on port `5432`)
- `parser/` — SQL lexer and recursive-descent parser
- `query-processor/` — Semantic `binder/`, `planner/` (logical plans), `optimizer/` (cost-based), and `physical-plan/` operators
- `execution-engine/` — DDL/DML/query execution, `PlanExecutor`, `evaluateExpression`, `processFromClause`, and transaction/`commitMutex` coordination
- `catalog/` — `Catalog`, `SchemaDescriptor`, `TableDescriptor`, `IndexDescriptor`, `Statistics`, `SystemTables`, and crash-safe `MANIFEST` persistence
- `storage/` — LSM-tree storage (`LSMTree`, `SSTable`, `WAL`, `UnifiedWal`, `IndexManager`, `SecondaryIndex`, `keyUtils`)
- `networking/pgwire/` — PostgreSQL v3 wire protocol (`PgWireServer`, `ProtocolHandler`, `MessageBuilder`, `QueryProxy`, `IntrospectionHandler`)
- `utils/` — Shared utilities (`Mutex`, key encoding, etc.)
- `tests/` — Jest test suites and `tests/sqllogictest/` SQL integration tests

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
- **SQL Logic Tests (`sqllogictest`):** Requires `sqllogictest` (`sqllogictest-rs`) on `PATH`. Spawns a clean temporary server automatically on ephemeral ports:
  ```bash
  # Run all .slt files
  ./run-tests
  # or via npm
  npm run slt

  # Run a single .slt file
  ./run-tests tests/sqllogictest/<suite>.slt
  ```
- **Port note:** Integration suites (`pgwire.test.js`, `transactions.test.js`, `persistence.test.js`, `checkpoint.test.js`, `scalability.test.js`, `statistics.test.js`) spawn a server on ports `3003` / `24443`. Ensure no stale `node` process is bound to `3003` before running them.

## Engineering Standards & Invariants

1. **ACID compliance:** Never break atomicity, consistency, isolation, or durability. Multi-LSM writes must go through `UnifiedWal`, concurrent commits/DDL must coordinate via `commitMutex`, and multi-step DDL must record pending markers in `MANIFEST` for crash recovery.
2. **Schema namespacing:** Tables and indexes are schema-namespaced (default `public`). Primary LSM keys follow `row:{schema}.{table}:{encodedPk}` and secondary index directories follow `data/indexes/{schema}.{index}/`. `rel_*` schema prefixes are reserved for system use.
3. **JSDoc:** Every exported JavaScript function must have a JSDoc comment.
4. **Comments:** Explain *why*, not *what*.
5. **No partial work:** No `TODO`s or partial implementations.
6. **Testing division (`sqllogictest` vs. Jest):**
   - **SQL Logic Tests (`tests/sqllogictest/*.slt`):** Mandatory for any new or modified SQL syntax, DDL/DML, expressions/functions, types, optimizer plans (`EXPLAIN`), or introspection commands. If a behavior can be expressed as SQL input → rows/ok/error output, test it in `.slt`.
   - **Jest (`tests/*.test.js`):** Reserve for behaviors `.slt` cannot express: on-disk storage/`MANIFEST` crash recovery, multi-client concurrency/OCC conflicts, raw PgWire wire framing/handshake/`SQLSTATE` codes, and white-box unit tests of internal data structures.
