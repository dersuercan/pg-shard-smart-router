# pg-shard-smart-router

A PostgreSQL wire-protocol (v3) smart shard router written in Go. Standard PostgreSQL clients (`psql`, `pgx`, `libpq`) connect directly to the router, which parses incoming SQL using PostgreSQL's own parser (`libpg_query`), routes queries across physical shards via consistent hashing, splits reads and writes across primaries and streaming replicas, and multiplexes client sessions over bounded per-shard connection pools.

## Architecture

```text
  psql / pgx / libpq
          │  PostgreSQL Wire Protocol v3 (Simple & Extended Query)
          ▼
┌────────────────────────────────────────────────────────────────┐
│                     pg-shard-smart-router                      │
│                                                                │
│  ┌──────────────────┐   ┌──────────────────┐   ┌────────────┐  │
│  │  Wire Frontend   │──▶│   SQL Analyzer   │──▶│   Router   │  │
│  │   (pgproto3)     │   │  (libpg_query)   │   │  Hash Ring │  │
│  └──────────────────┘   └──────────────────┘   │  R/W + RYOW│  │
│                                                └─────┬──────┘  │
│  ┌──────────────────┐   ┌──────────────────┐         │         │
│  │    Admin API     │   │  Health Checker  │◀────────┤         │
│  │ /admin /metrics  │   │  (SELECT 1 loop) │         │         │
│  └──────────────────┘   └──────────────────┘         ▼         │
│                                             ┌────────────────┐ │
│                                             │ Per-Node Pools │ │
│                                             └───────┬────────┘ │
└─────────────────────────────────────────────────────┼──────────┘
                             ┌────────────────────────┴────────────────────────┐
                             ▼                                                 ▼
                  ┌────────────────────┐                            ┌────────────────────┐
                  │      shard-0       │                            │      shard-1       │
                  │ Primary ──▶ Replica│                            │ Primary ──▶ Replica│
                  └────────────────────┘                            └────────────────────┘
```

## Key Features

- **Real PostgreSQL Wire Protocol v3**: Speaks Simple Query (`Query`) and Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Sync`) protocols via `pgproto3/v2`, supporting both `psql` and `pgx/v5` (including parameterized `$1` queries).
- **AST-Based SQL Routing (`libpg_query`)**: Extracts the configured shard key column (default `tenant_id`) from `SELECT`, `INSERT`, `UPDATE`, and `DELETE` ASTs—including table-qualified columns, type casts (`'42'::text`), and bind parameters (`$1`).
- **Session-Level Tenant Fallback**: Queries without an explicit shard key predicate fall back to session context set via:
  - Connection username suffix: `user=postgres.<tenant>`
  - Startup options: `options=-c app.tenant_id=<tenant>`
  - Session SQL: `SET app.tenant_id = '<tenant>'` / `RESET app.tenant_id`
- **Consistent Hash Ring**: Virtual-node SHA-256 ring (`virtual_nodes: 128`) for deterministic, balanced tenant-to-shard mapping.
- **Read/Write Splitting & Read-Your-Own-Writes (RYOW)**:
  - `SELECT` statements route round-robin to healthy read replicas.
  - Writes, `SELECT ... FOR UPDATE`, and explicit transactions (`BEGIN ... COMMIT`) pin to the shard primary.
  - Lazy transaction `BEGIN` defers primary acquisition until the first statement inside the transaction resolves its shard, and rejects cross-shard transactions cleanly (`SQLSTATE 0A000`).
  - After a write on a shard, reads from that session pin to primary for `ryow_window` (default `2s`) to prevent stale replica reads.
- **Per-Node Connection Pooling & Active Health Checks**: Bounded transaction-mode connection pools per primary/replica, paired with a background health prober that ejects unhealthy replicas (falling back seamlessly to primary) and surfaces clean Postgres errors (`57P03`) if a primary is unreachable.
- **Observability & Admin API**:
  - `GET /healthz` — cluster liveness
  - `GET /admin/shards` — live shard topology, node health latencies, and pool utilization
  - `GET /admin/route?key=<tenant>&op=read|write` — inspect routing decisions
  - `GET /metrics` — Prometheus counters & latency histograms

## Project Structure

```text
pg-shard-smart-router/
├── cmd/router/           # CLI entrypoint, slog setup, graceful shutdown
├── configs/              # YAML configuration
├── deploy/               # Docker Compose 2-shard primary+replica cluster
├── internal/
│   ├── admin/            # HTTP /healthz, /admin/*, and /metrics server
│   ├── config/           # Config loading, defaults, and validation
│   ├── health/           # Background node health prober
│   ├── metrics/          # Prometheus metrics registry
│   ├── parser/           # libpg_query SQL AST analyzer
│   ├── pool/             # Per-node bounded Postgres wire connection pools
│   ├── protocol/         # PostgreSQL v3 wire-protocol server & session state
│   └── router/           # Consistent hash ring, R/W split, and RYOW logic
├── tests/                # End-to-end integration tests (build tag: integration)
└── Makefile
```

## Quickstart (60 Seconds)

### 1. Start the 2-Shard Primary + Streaming Replica Cluster
```bash
make up
```
This spins up 4 PostgreSQL 16 containers:
- `shard-0-primary` (`:5433`) → `shard-0-replica-0` (`:5434`)
- `shard-1-primary` (`:5435`) → `shard-1-replica-0` (`:5436`)

### 2. Run the Router
```bash
make run
```
The router listens for PostgreSQL clients on `:6432` and serves the Admin/Metrics API on `:8080`.

### 3. Query with `psql`
```bash
psql "postgres://postgres:postgres@127.0.0.1:6432/app?sslmode=disable"
```

```sql
-- Writes route to the owning shard's primary
INSERT INTO events (tenant_id, event_type, payload) VALUES ('acme', 'signup', '{"plan":"pro"}');
INSERT INTO events (tenant_id, event_type, payload) VALUES ('globex', 'signup', '{"plan":"free"}');

-- Immediate read pins to primary (RYOW)
SELECT tenant_id, payload, pg_is_in_recovery() FROM events WHERE tenant_id = 'acme';

-- Wait >2s (RYOW window expires): read routes to the streaming replica (pg_is_in_recovery = t)
SELECT tenant_id, payload, pg_is_in_recovery() FROM events WHERE tenant_id = 'acme';

-- Session-level tenant context fallback
SET app.tenant_id = 'acme';
SELECT count(*) FROM events;
```

### 4. Inspect Health, Pools, and Metrics
```bash
curl -s http://127.0.0.1:8080/admin/shards | jq
curl -s "http://127.0.0.1:8080/admin/route?key=acme&op=read" | jq
curl -s http://127.0.0.1:8080/metrics | grep pg_shard_router_
```

## Testing

```bash
# Unit tests (no Docker required)
make test

# End-to-end integration tests against the Docker Compose cluster
make up
make test-integration
make down
```

## Design Tradeoffs & Limitations

- **Single-Shard Transactions**: Cross-shard transactions are rejected rather than implementing 2PC, keeping latency predictable and avoiding distributed lock coordination.
- **No Cross-Shard Scatter-Gather (Yet)**: Queries without a shard key (and without session tenant context) return a clean `0A000` error instead of fanning out across all shards.
- **Backend Authentication**: Backend connections support `trust`, `password`, and `md5` authentication; SCRAM-SHA-256 and frontend TLS termination are left as next steps.
