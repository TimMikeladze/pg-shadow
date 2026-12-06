# A Postgres cache that never serves stale data

*2026-12-06*

pgshadow is a caching proxy for Postgres. Applications connect to it instead of Postgres, and only the host and port change. Plain `SELECT`s over tables you opt in are answered from a cache, and every cached result is checked against Postgres before it's returned. If anything the result depends on has changed, or the check can't finish, the query goes to Postgres.

The code, the benchmark scripts and every raw result quoted below are in [the repo](../../README.md).

## The problem with caching Postgres

The usual ways to cache query results each give something up:

- A TTL cache serves stale rows for up to the TTL after a write. You pick how stale is acceptable.
- Invalidating from the application means every code path that writes has to know which cache keys it affects. Writes from triggers, other services, migrations, cron jobs or someone in `psql` don't go through that code, and their changes stay invisible until the entry expires.
- Read replicas lag, and moving reads to them makes the application think about which reads can tolerate lag.

All three keep the decision outside Postgres, which is the one place that knows whether a table has changed. pgshadow asks Postgres on every hit. The cache stores the result and the moment it was read, and Postgres says whether anything written since then touches it.

## How the never-stale check works

### The changelog trigger

`pgshadow enable orders` installs a statement-level trigger on `orders`. On every write it inserts one row into `pgshadow.changelog`:

```sql
CREATE TABLE pgshadow.changelog (
    rel  oid         NOT NULL,   -- the table
    xid  xid8        NOT NULL,   -- the writing transaction
    at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (rel, xid)
);
```

The insert uses `ON CONFLICT DO NOTHING`, so it's one row per table and transaction, not per row written. `TRUNCATE`, `COPY`, `MERGE`, `ON CONFLICT` and foreign-key cascades all fire it. The trigger is `ENABLE ALWAYS`, so `session_replication_role = replica` doesn't skip it.

The row is written inside the writing transaction. Until that transaction commits, nobody else can see the row, and if it rolls back the row never existed. That's what lets the check below ignore writers that haven't committed.

### The snapshot taken before the query

On a miss, the proxy sends `pg_current_snapshot()` on the client's own connection, in the same network write as the query, so it runs right before it. A snapshot looks like `1042:1047:1042,1045`:

- `xmin` 1042: every transaction below it has finished.
- `xmax` 1047: one past the highest finished transaction. Nothing at or above it is visible to the snapshot.
- `xip` 1042, 1045: transactions between the two that were still in progress.

The result is stored with that snapshot, along with the table states, a hash of the user-defined catalog (functions, operators, types, casts, collations) and a hash of the server's result-affecting settings. All of these are read before the query runs. If something changes between the snapshot and the query, the query may see the change but the stored snapshot doesn't, so validation fails later. That costs a needless miss, not a stale hit.

Since the snapshot travels with the query, a miss still costs one round trip.

### Checking on a hit: pgshadow.validate()

A hit calls `pgshadow.validate()`, which answers, for every table the query read: has a transaction that this snapshot couldn't see committed a write since? For the snapshot above and a query over `orders`, that is one index probe for a committed changelog row for `orders` with `xid >= 1047` or `xid IN (1042, 1045)`:

- xid 1040 committed before the snapshot: the cached result already includes it.
- xid 1042 was running at the snapshot and committed later: invalid.
- xid 1047 wasn't visible to the snapshot and has committed: invalid.
- xid 1045 is still running at the check: its row isn't visible yet, and the cached result still matches what Postgres would return right now.
- A write to `customers` doesn't touch a query that only read `orders`.

The same call also checks that each table is still opted in with the same fingerprint (columns, types followed recursively, the trigger and its state, RLS, inheritance, the Timescale chunk set), that every name still resolves to the same table for that session's `search_path` and role, that the role still has `SELECT`, and that the catalog hash, settings hash and boot token are unchanged. The boot token lives in an `UNLOGGED` table, which crash recovery, failover and restores empty, so transaction ids reused after one of those can't validate an old entry.

Checks are batched. One call validates up to 256 cached results (`check.max_batch`), and costs Postgres 0.2 to 0.3 ms per batch. Against a distant database each check connection keeps up to 8 batches in flight. A check that takes longer than `check.timeout` (250 ms) sends the query to Postgres instead.

Inside a transaction, a hit first takes the same `ACCESS SHARE` locks the query would have held, then asks Postgres whether the transaction is READ COMMITTED and has written nothing, and only then validates.

## What gets cached

A request is cached when the statement is a single plain `SELECT` (joins, CTEs, aggregates and window functions are fine) that only uses built-in deterministic functions, every table it reads is opted in, and the session is in autocommit or a READ COMMITTED transaction that hasn't written anything.

Anything that reads the clock or session state is never cached: `now()`, `'today'::date`, `random()`, sequences, text cast to a date or time type. Partitions, inheritance children, views, unlogged tables, tables with row-level security and logical-replication targets can't be opted in. Timescale hypertables can. Sessions with temporary tables are never cached.

A statement shape runs on Postgres and is timed once before it can be cached, and stays cacheable only while its average stays at or above `cache.min_query_time` (3 ms). Below that, a check costs Postgres more than it saves. The network round trip is subtracted from that timing, measured with `SELECT 1` every 2 s; without it, a database 20 ms away makes every statement look slow enough to cache. And after 500 checks of a statement, the proxy stops caching it for 60 s when over 80% of the checks failed, or when the failed checks cost more round trips than the hits saved.

Results are keyed by the exact request bytes plus role, database, `search_path`, output settings and encoding. The full key is compared on every lookup, so a hash collision can't return the wrong result.

## Transparency

Each client connection gets its own Postgres connection (session mode), and pgshadow forwards bytes verbatim. Transactions, prepared statements, `COPY`, `LISTEN`, temp tables, errors, notices and cancels behave as they do against Postgres. Authentication is relayed to Postgres, so applications keep their credentials. With SQLAlchemy the URL is the only change:

```python
engine = create_engine("postgresql+psycopg://app:secret@pgshadow-host:6432/tsdb")
```

Writes pay one small insert per transaction and table. Taking pgshadow out means pointing the applications back at Postgres and running `pgshadow disable` on the tables.

The cost of session mode is that there's no transaction pooling. Put PgBouncer behind pgshadow if you need it.

## Benchmarks

Setup: pgbench on one Fly Machine in `sjc`, pgshadow on its own 2 vCPU Machine, and Postgres 18 either on an 8 vCPU Fly Machine 0.6 ms away, or on Neon autoscaling to 8 CU in us-west-2, 23 ms away. Fly has no Oregon region, so every Neon number carries a 23 ms round trip an app in us-west-2 wouldn't have. Each run is 20 s, `check.connections = 2`, against a 200k-row table, with a fresh proxy and an empty cache. The report query is a `GROUP BY` over all 200k rows.

| workload, 32 clients | Fly direct | Fly through pgshadow | Neon direct | Neon through pgshadow |
|---|---:|---:|---:|---:|
| report query | 150 tps, p50 219 ms | 7,743 tps, p50 3.9 ms | 222 tps, p50 138 ms | 996 tps, p50 27 ms |
| same, 64 clients | 170 tps | 12,903 tps | 267 tps | 1,887 tps |
| per-customer report, 50 parameter variants | 544 tps | 7,677 tps | 626 tps | 939 tps |
| primary-key lookup (passes through) | 25,250 tps | 12,450 tps | 1,336 tps | 1,190 tps |

![Report query throughput on Fly and Neon](../img/cloud-clients.svg)

On Fly, Postgres runs out of CPU at about 150 to 170 tps on the report query. Through pgshadow every request after the first is a hit, and a hit takes 2.5 ms at 1 client and 4.7 ms at 64. On Neon each hit still costs the 23 ms check round trip, so pgshadow removes the query's execution time and the queueing behind a busy Postgres, not the network: 25 to 29 ms at the median against 43 to 243 ms direct.

![Postgres execution time per request](../img/cloud-postgres-time.svg)

At a fixed 100 requests/s, which Postgres handles on its own, the report costs Postgres 29.7 ms (Fly) or 36.9 ms (Neon) of execution per request directly, and 1.34 or 0.90 ms through pgshadow. What's left is the validation.

![Read throughput under a steady write rate](../img/cloud-write-rate.svg)

Every write invalidates the table's cached results. On Fly at 1 UPDATE/s 99% of per-customer reads still hit, and at 10/s 84% hit and throughput is 4.7 times direct. At 100/s the statement stops being cached and throughput matches Postgres. On Neon caching only pays while nearly every read hits: 95% hit at 1 UPDATE/s, and from 10/s the statement passes through at 5% below direct.

The trigger adds 0.04 to 0.06 ms of Postgres execution per single-row UPDATE. On Fly that took UPDATE throughput from 8,917 to 8,715 tps.

Locally, with Postgres in Docker limited to 4 CPUs and pgshadow and pgbench next to it on an 18-core laptop, the report query went from 166 to 30,574 tps at 32 clients. There's no network hop there, so read it as the ceiling of the proxy, not what a deployment gets.

![Throughput at 32 clients, local](../img/throughput.svg)

Every run, the per-run environment and the scripts are in [docs/benchmarks.md](../benchmarks.md) and [bench/results](../../bench/results).

## When it doesn't help

- Cheap queries. Anything under `min_query_time` passes through, and pays an extra hop. Primary-key lookups through a proxy on its own Fly Machine ran at half the direct rate (12,450 against 25,250 tps). As a sidecar on the client Machine they ran at 90% (22,088 against 24,496 tps).
- Tables written many times a second. Every write invalidates every cached result on that table; at 100 UPDATEs/s the hit rate was 0.0% on both Fly and Neon.
- A distant database whose tables are written several times a second. A hit still costs a round trip, and a failed check is followed by the query. On Neon, 23 ms away, 1 UPDATE/s still gave 95% hits and 924 tps against 577 direct; at 10 UPDATEs/s the cooldown turned caching off and reads ran 5% below direct.
- Transaction pooling. pgshadow is session mode only.
- Writes that skip statement triggers: writing straight into Timescale chunk tables, or third-party logical replication apply. Don't opt in tables written that way.

pgshadow helps when reads take several ms or more on Postgres, repeat, and their tables change less often than they're read: dashboards, reports, catalog and settings pages. If most of an application's traffic is cheap, point only the read-heavy part at pgshadow.

## How it was tested

The integration suite runs the proxy in front of Postgres. Its staleness oracle has writers increment counters, directly and through the proxy, in short and long transactions, recording when each commit was acknowledged. Readers query through the proxy and record when each read started. A read is stale if it returns a value older than one whose commit was acknowledged before the read started, which is exactly what Postgres guarantees.

| run | reads | cache hits | writes | stale reads |
|---|---:|---:|---:|---:|
| local, 300 s | 1,281,037 | 916,949 | 118,458 | 0 |
| Fly Postgres, 120 s | 198,691 | 98,999 | 42,176 | 0 |
| Neon, 120 s | 12,001 | 6,661 | 2,416 | 0 |

To check the oracle itself, I injected a read of all zeros at the end of a 3 s run. It reported 16 violations, one per row.

Verify mode re-runs hits on Postgres and compares the bytes. With every hit verified for 60 s, 16 readers and 20 UPDATEs/s, there were 0 mismatches: 5,473 identical locally, 4,680 on Fly and 2,192 on Neon. The rest were writes that committed between the check and the re-run.

The code went through two independent correctness reviews. Every finding has a regression test in the integration suite, and each test was checked to fail with its fix removed. The cloud runs found more problems, none of which served a stale result but each of which made pgshadow slower than it should have been: `min_query_time` counting the network, a check that read the whole changelog, a fixed pipeline depth that hurt a fast network, a cooldown that fired during warm-up. Each of those has a test that fails on the old code; the timing tests run the proxy through a TCP relay that adds 10 ms each way. The list is at the end of [docs/benchmarks.md](../benchmarks.md#what-the-cloud-runs-changed).

At the time of the benchmarks: 20 unit tests, 43 integration tests, 38 SQL scenarios for `validate()` and 11 psycopg and SQLAlchemy tests, all passing.

pgshadow hasn't been tested against Timescale Cloud itself. The suite runs on Postgres 16 and 18, and the oracle has also run against Neon.

## Quick start

```bash
# 1. Install the pgshadow schema (one statement trigger per opted-in table, a change log,
#    and the validation functions). Idempotent; rerun after upgrading pgshadow.
pgshadow -c pgshadow.toml install

# 2. Opt tables in.
pgshadow -c pgshadow.toml enable orders customers public.invoices
pgshadow -c pgshadow.toml status

# 3. Run the proxy and point applications at it.
pgshadow -c pgshadow.toml serve
```

Settings are in [pgshadow.example.toml](../../pgshadow.example.toml). Set `upstream.host` to the Postgres your applications use and `check.dsn` to the same database; the proxy refuses to cache on a standby. With Docker:

```bash
docker build -t pgshadow .
docker run -p 6432:6432 -v $PWD/pgshadow.toml:/etc/pgshadow.toml pgshadow -c /etc/pgshadow.toml serve
```

`GET /readyz` on the admin port says when the check connections are up, and `POST /cache/disable` turns caching off without dropping connections. The README covers deployment, the summary log line and the full list of limitations.
