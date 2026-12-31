# MotionDB

A database written in Rust, combining high performance, ACID reliability, enhanced security, and AI-native capabilities.

## What is this?

MotionDB is an experimental Rust database for exploring SQL execution, storage, distributed consensus, and vector search. The current server uses undo logs and row locks. Full MVCC isolation and crash recovery still need verification.

The goal: understand how databases really work under the hood -- not just the theory, but the actual implementation details that make them fast, reliable, and secure.

## Features

### Storage Engine (SageTree)
- SageTree B+Tree variant with Bw-tree-style delta chains and fractional cascading
- MVCC-aware index structure designed for snapshot isolation
- Bloom filter integration for fast negative key lookups
- Buffer pool with clock-sweep eviction
- **Disk persistence** via `Pager` trait abstraction (`MemoryPager` / `FilePager`)
- Write-ahead logging for durability

### LSM-KV Engine
- Log-Structured Merge Tree key-value store with leveled compaction
- WAL with CRC32 checksummed records for crash recovery
- Manifest persistence and replay on startup
- Background compaction with condvar signaling

### Distributed Consensus (Raft++)
- Full Raft implementation with leader election
- Parallel commit optimization for better P99 latency
- Leader leases to reduce read latency

### SQL Query Engine
- PostgreSQL syntax via `sqlparser`, converted to MotionDB expressions
- `TRIM`, `POSITION`, `REPLACE`, and `STRING_AGG` with per-row delimiters
- Text-backed JSON and JSONB with `->`, `->>` and `@>`; UUID v4 generation with `gen_random_uuid()`
- Cost-based query optimizer with rule-based rewrites
- Vectorized execution using a pull-based iterator model
- Query plan caching for repeated queries
- Result caching with automatic invalidation on DML/DDL

### Transactions
- `BEGIN`, `COMMIT`, and `ROLLBACK` with undo logging for inserts, updates, and deletes
- Nested `SAVEPOINT`, `ROLLBACK TO`, and `RELEASE SAVEPOINT`
- Single-table `SELECT ... FOR UPDATE` and `FOR SHARE`, with optional `NOWAIT`. Conflicting writes wait up to two seconds. Ordinary reads can see uncommitted changes.

### PostgreSQL connections

Use the PostgreSQL listener (default port 5431) only on a trusted local network. It currently uses a no-authentication startup handler with system privileges. The gRPC authentication and TLS settings do not protect this listener.

Each socket leases a session from a pool bounded by `--max-connections`. Disconnecting rolls back any open transaction. The extended protocol caches up to 100 parsed templates per connection and binds parameters as typed expression values.

```sql
CREATE TABLE events (id INT PRIMARY KEY, payload JSONB);
INSERT INTO events VALUES (1, '{"status":"new"}');
BEGIN;
SELECT payload->>'status' FROM events WHERE id = 1 FOR UPDATE;
SAVEPOINT before_edit;
UPDATE events SET payload = '{"status":"sent"}' WHERE id = 1;
ROLLBACK TO before_edit;
COMMIT;
```

Use `COPY events FROM STDIN WITH (FORMAT csv, HEADER true)` or `COPY events TO STDOUT` through a PostgreSQL client. Text, CSV, and binary transfers use the client connection. Each import buffers up to 16 MiB and 100,000 rows. Binary COPY supports booleans, 16/32/64-bit integers, floats, text, blobs, JSON, and JSONB.

### Security (Zero Trust)
- **Authentication**: PBKDF2-HMAC-SHA256 password hashing (600,000 iterations), API keys with O(1) reverse-index lookup, HMAC-SHA256 JWT tokens with constant-time signature verification
- **Authorization**: Role-Based Access Control (RBAC) with role inheritance, table/database/global permission granularity, built-in protected superuser role
- **Audit**: Tamper-proof hash-chained audit log (SHA-256), thread-safe with single-lock atomicity, integrity verification survives entry eviction, SIEM-exportable JSON
- **Transport**: TLS 1.2+ encryption, mutual TLS (mTLS) client certificate verification
- **Account security**: Automatic lockout after 5 failed attempts, password change support, empty password rejection

### gRPC Network Layer
- Full gRPC API: Execute, ExecuteStream, Prepare, BeginTransaction, Commit, Rollback, Ping, ServerInfo
- All endpoints authenticate requests (enforced or permissive mode)
- Proper error codes: `AUTHENTICATION_FAILED` (41), `AUTHORIZATION_FAILED` (42)
- Audit logging of all auth events with client IP extraction
- TLS/mTLS configurable from PEM files or bytes

## Quick Start

```bash
# Clone and build
git clone https://github.com/saikiranreddy2710/motiondb.git
cd motiondb
cargo build --release

# Start the server
./target/release/motiond

# In another terminal, connect with the CLI
./target/release/motion
```

Once connected:

```sql
MotionDB> CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT);
OK

MotionDB> INSERT INTO users VALUES (1, 'Alice', 'alice@example.com');
Inserted 1 row

MotionDB> SELECT * FROM users;
+----+-------+-------------------+
| id | name  | email             |
+----+-------+-------------------+
| 1  | Alice | alice@example.com |
+----+-------+-------------------+
1 row (0.002s)
```

## Project Structure

```
crates/
├── motion-common     # Shared types, config, errors, memory utilities
├── motion-cache      # Bloom filters, LRU/ARC caches, query result cache
├── motion-storage    # SageTree index, buffer pool, page layout, io_uring
├── motion-buffer     # Standalone buffer pool components
├── motion-wal        # Write-ahead log with group commit
├── motion-kv         # LSM-tree key-value engine with WAL + compaction
├── motion-raft       # Distributed consensus (Raft++)
├── motion-sql        # Parser, planner, optimizer, executor
├── motion-query      # Logical/physical query planning and operators
├── motion-txn        # Transaction manager (2PL, deadlock detection)
├── motion-mvcc       # Multi-version concurrency control
├── motion-security   # Authentication, RBAC authorization, audit log
├── motion-hnsw       # HNSW vector index for similarity search
├── motion-server     # Database server, session management, gRPC API
├── motion-client     # Rust client library
├── motion-proto      # gRPC protocol definitions (protobuf)
├── motion-cli        # Command-line interface
├── motion-test       # Integration and end-to-end tests
└── motion-bench      # Microbenchmarks and performance experiments
```

## Architecture

```
┌─────────────┐     gRPC/TLS     ┌──────────────────────────────────────┐
│   Client    │ ────────────────▶│           Server (motiond)            │
│  (motion)    │                  │                                      │
└─────────────┘                  │  ┌──────────────────────────────┐    │
                                 │  │     Security Layer            │    │
                                 │  │  Authentication (PBKDF2/JWT) │    │
                                 │  │  Authorization (RBAC)        │    │
                                 │  │  Audit Log (hash-chained)    │    │
                                 │  └──────────────┬───────────────┘    │
                                 │                 │                    │
                                 │  ┌──────────────▼───────────────┐    │
                                 │  │     SQL Engine               │    │
                                 │  │  Parser → Optimizer →        │    │
                                 │  │  Physical Plan → Executor    │    │
                                 │  └──────────────┬───────────────┘    │
                                 │                 │                    │
                                 │  ┌──────┬───────▼──────┬────────┐   │
                                 │  │ Txn  │   Storage    │  Raft  │   │
                                 │  │ Mgr  │   Engine     │Consensu│   │
                                 │  │(MVCC)│(SageTree+WAL)│   s    │   │
                                 │  └──────┴──────────────┴────────┘   │
                                 └──────────────────────────────────────┘
```

## What Works

- CREATE/DROP TABLE with IF EXISTS/IF NOT EXISTS
- INSERT, SELECT, UPDATE, DELETE
- WHERE clauses with AND/OR and comparison operators
- ORDER BY and LIMIT
- COUNT, SUM, AVG, MIN, MAX aggregations
- GROUP BY with HAVING
- Primary key constraints
- Multi-database support (CREATE/DROP/USE DATABASE, SHOW DATABASES)
- SHOW TABLES, DESCRIBE TABLE
- Basic query optimization (predicate pushdown, projection pruning)
- On-demand table reads and direct in-memory lookups for equality filters on complete primary keys (including composite keys). Partial keys, incompatible encodings and prebuilt storage use scans.
- Query plan caching and result caching
- Disk persistence for SageTree (via FilePager) and LSM-KV
- SQL WAL archiving for the default database (automatic SQL redo is incomplete)
- TLS/mTLS encrypted connections
- Authentication (PBKDF2 passwords, API keys, JWT tokens)
- RBAC authorization with role inheritance
- Tamper-proof audit logging

## Table maintenance

```sql
VACUUM events;
ANALYZE events;
EXPLAIN SELECT * FROM events WHERE kind = 2;
VACUUM ANALYZE;  -- all tables in the current database
```

`VACUUM` flushes the latest buffered version of each key, applies deletions and consolidates SageTree leaf deltas. It blocks reads and writes on the table during cleanup. It does not shrink the file or implement `VACUUM FULL`. A failed flush keeps pending changes in memory for retry. Maintenance is not a backup or a crash recovery mechanism.

`ANALYZE` scans live rows and collects row counts, widths, distinct counts, null fractions and column ranges. Single-table `EXPLAIN` uses the snapshot for cost and row estimates, including equality and null filters. Statistics are shared across sessions, kept in memory and refreshed manually. Run it again after major changes or a restart.

Both commands accept one table or no table. With authorization enabled, they require `ALTER` on the table or database respectively. Because the engine applies transactional writes eagerly, finish explicit transactions across all sessions on the server before running maintenance. Prefer a quiet period for database-wide operations; tables are processed individually.

## Statement monitoring

```sql
SELECT query, calls, rows, errors, total_exec_time, mean_exec_time, max_exec_time
FROM pg_stat_statements ORDER BY total_exec_time DESC;
```

The in-memory view reports authorized SELECT and DML executions, including execution errors, grouped by normalized SQL for the current database and username. Times are milliseconds. The server tracks up to 1,024 groups, evicting an infrequently called group at capacity. Queries against the view do not count themselves. Comments are removed and numeric and string literals are replaced with placeholders. Identifiers remain visible. Unauthenticated PostgreSQL connections share the system identity. This is a subset of the PostgreSQL extension.

## Table permissions

```sql
GRANT SELECT, INSERT ON TABLE events TO analyst;
REVOKE INSERT ON TABLE events FROM analyst;
```

Use an authenticated superuser session with pre-existing roles (`Authorizer::create_role`). SQL permission changes reject the default system identity, including the unauthenticated PostgreSQL listener. Enable RBAC to enforce grants. Grants are in memory, apply to one table in the current database, and must be issued outside transactions. `ALL` expands to SELECT, INSERT, UPDATE and DELETE. Revoking a direct grant leaves inherited permissions intact.

## WAL archives

```sh
cargo run -p motion-server --bin motiond -- --host 127.0.0.1 \
  --data-dir ./data --wal-archive-dir ./archive
```

Use a dedicated archive directory per database instance, separate from the live WAL directory. `MOTION_WAL_ARCHIVE_DIR` sets the same option. Enabling it records net SQL row changes at commit in the default `motiondb` database. Completed segments are copied synchronously on rotation and graceful shutdown. Existing destinations must match byte for byte. Archive failures retain the live segment for retry. Keep both directories private: row data is stored unencrypted. Monitor free space and manage archive retention separately.

This covers transactional INSERT, UPDATE and DELETE. DDL, TRUNCATE and other databases are outside the archived SQL stream. Automatic redo of archived SQL changes and point-in-time recovery are not implemented. Maintain separate database backups.

## Running Tests

```bash
# Run all tests
cargo test --all

# Run with output
cargo test --all -- --nocapture

# Run specific crate
cargo test -p motion-security

# Run specific test
cargo test -p motion-sql test_select_where
```

The Wave 5 development snapshot passed 1,268 tests locally, with 23 ignored. Run `cargo test -p motion-server --test wave4 --test wave5` for PostgreSQL client and archive integration tests.

## Configuration

The server can be configured via `motiondb.toml`:

```toml
host = "127.0.0.1"
port = 5432
data_dir = "./data"
buffer_pool_mb = 128
query_timeout_secs = 300

# TLS (optional)
tls_cert = "/path/to/server.crt"
tls_key = "/path/to/server.key"
tls_ca_cert = "/path/to/ca.crt"  # enables mTLS
```

Or via command line:

```bash
motiond --port 5432 --data-dir ./data
```

## Using the Client Library

```rust
use motion_client::{Client, ClientConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect("localhost:5432").await?;

    client.execute("CREATE TABLE users (id INT, name TEXT)").await?;
    client.execute("INSERT INTO users VALUES (1, 'Bob')").await?;

    let rows = client.query("SELECT * FROM users").await?;
    for row in rows {
        println!("{:?}", row);
    }

    Ok(())
}
```

## Security Model

MotionDB implements a Zero Trust security model:

1. **Never trust, always verify** -- every gRPC request is authenticated
2. **Least privilege** -- RBAC ensures users only access what they need
3. **Assume breach** -- tamper-proof audit trail detects post-compromise analysis

### Authentication

| Method | Description |
|--------|-------------|
| PBKDF2-HMAC-SHA256 | Password auth with 600,000 iterations, random 16-byte salt |
| API Keys | `nxk_` prefixed tokens, O(1) lookup via reverse index |
| JWT (HMAC-SHA256) | Stateless tokens with constant-time signature verification |

Account lockout triggers after 5 consecutive failed attempts.

### Authorization (RBAC)

Permissions can be granted at three levels:
- **Global**: server-wide (`Permission::Global`)
- **Database**: all tables in a database (`Permission::Database`)
- **Table**: specific table (`Permission::Table`)

Roles support inheritance. The built-in `superuser` role cannot be dropped.

### Audit Log

Every query, authentication event, schema change, and data modification is recorded in a hash-chained log. Each entry includes a SHA-256 hash linking it to the previous entry, making any tampering detectable via `verify_integrity()`.

## Performance

`motion-bench` contains Criterion-based microbenchmarks for the storage engine (`SageTree`), SQL/database layer, and caches (LRU/ARC/Bloom).

On a recent M-series MacBook (bench profile, in-memory, `cargo bench -p motion-bench -- --quick`), representative numbers are:

- SageTree point lookups: **3.5-5.5M keys/sec** (depending on tree size)
- SageTree sequential inserts: **~0.6M keys/sec**
- End-to-end `INSERT + SELECT` workload: **~150-180k rows/sec**

These are single-node, in-memory figures primarily useful for regression tracking.

## References

Papers and resources that helped:

- [Raft Consensus Algorithm](https://raft.github.io/raft.pdf)
- [Architecture of a Database System](https://dsf.berkeley.edu/papers/fntdb07-architecture.pdf)
- [A Critique of ANSI SQL Isolation Levels](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/tr-95-51.pdf)
- [The Design and Implementation of Modern Column-Oriented Database Systems](https://stratos.seas.harvard.edu/files/stratos/files/columnstoresfntdbs.pdf)
- [OWASP Key Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Key_Management_Cheat_Sheet.html)
- [PBKDF2 (RFC 8018)](https://datatracker.ietf.org/doc/html/rfc8018)

## Contributing

This is primarily a learning project, but if you find bugs or have suggestions, feel free to open an issue.

## License

MIT
