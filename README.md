# Querying data that keeps changing: primary-key table + incremental MV vs ReplacingMergeTree

Question: when 10,000 rows per second are being upserted (most of them updates to existing rows),
how fast can you query the current state, and how fresh is it?

- **StarRocks / PhoenixAI**: primary-key table (updates replace rows at write time) plus two
  incremental materialized views that are refreshed back to back.
- **ClickHouse**: `ReplacingMergeTree`. Duplicates are removed by background merges, so queries
  that must not double count use `FINAL`.

## Setup

| | StarRocks / PhoenixAI | ClickHouse |
|---|---|---|
| Service | PhoenixAI Cloud elastic cluster, 26.3.1-ee | ClickHouse Cloud, 26.8 |
| Compute | 3 CN x 16 vCPU (48 vCPU), 50 GB memory limit per CN | 1 replica, 48 vCPU, 192 GiB |
| Region | AWS us-west-2 | AWS us-west-2 |
| Client | one EC2 m6i.2xlarge in us-west-1 (~20 ms round trip to both services) | same |

ClickHouse runs one replica with the same vCPU count as the StarRocks cluster, so a single query can use all 48 vCPU.

## Data

Synthetic general-ledger data, generated in StarRocks with SQL (`schema.py`) and copied to ClickHouse
with the `mysql()` table function. `setup.py check` confirms both engines hold the same rows.

- `account`: 200 tenants x 300 accounts.
- `ledger_line`: 100M rows, 24 months, 200 tenants. Tenant sizes are skewed: the largest holds ~17%.
- Primary key / sorting key: (tenant_id, txn_id, line_seq, txn_date). Partitioned by month on both.

## Workload

Writes, the same on both engines:

- 32 writer schedules, each releasing 1,000-row batches as a Poisson process at 0.3125 batches/s
  (10,000 rows/s offered). Batches are sent open loop: a slow write does not delay the next batch.
  Every run wrote 1,333,000 rows in 135 s on both engines (about 9,900 rows/s), with no write errors.
- 80% of rows overwrite an existing key with a new amount and transaction type; 20% use new keys. The key sequence is
  seeded, so the "new" keys of the first run already exist in later runs and become updates too.
- Both engines batch on the server side and acknowledge only when the data is visible:
  StarRocks Stream Load with merge commit (`merge_commit_async=false`, 500 ms window);
  ClickHouse `async_insert=1, wait_for_async_insert=1` (500 ms window).
- ClickHouse `FINAL` queries run with `do_not_merge_across_partitions_select_final=1` and the query cache off;
  StarRocks queries run with the query cache off.

Queries, one client thread, run round robin under the write load:

- **QS**: monthly totals per account type for 64, 96 or 128 tenants, one transaction type.
- **QM**: monthly P&L by account and offset account for one account group; joins the account table twice.

Each query runs in three forms that return the same rows (`check.py` verifies this with no writes running):

| Form | Engine | Reads |
|---|---|---|
| `*_raw` | StarRocks | the primary-key table |
| `*_imv` | StarRocks | the incremental MV |
| `*_ch` | ClickHouse | the ReplacingMergeTree table with `FINAL` |

Freshness: a canary row is written every second to a separate tenant. A probe polls every 100 ms and
records when it becomes visible in the base table and, on StarRocks, in each MV.

Before the runs, StarRocks collects full optimizer statistics on both tables, and ClickHouse runs
`OPTIMIZE TABLE ... FINAL` so it starts from fully merged parts (its best case for `FINAL`).

Each engine is run three times for 135 s; the first 15 s of queries are skipped as warm-up.
We report the median of the three runs. All runs are in `results/raw/rt.jsonl`.

## Run

```bash
export SR_HOST=... SR_USER=... SR_PASSWORD=...   # StarRocks / PhoenixAI (MySQL port 9030, Stream Load on 443)
export CH_HOST=... CH_USER=default CH_PASSWORD=... # ClickHouse Cloud (HTTPS 8443)
./run_all.sh
```

Python 3 standard library plus `pymysql`. `summarize.py` rebuilds `results/summary.json` from `results/raw/rt.jsonl`.

**Credentials.** `setup.py ch_load` copies the data with ClickHouse's `mysql()` table function, so the StarRocks
user and password it uses are sent to the ClickHouse service inside the SQL text (and may appear in its query log).
Create a temporary StarRocks user with `SELECT` on the benchmark database only, pass it as
`SR_READ_USER` / `SR_READ_PASSWORD`, and drop it after loading. Use a disposable cluster and service, and
rotate or delete their credentials when you are done.

## Limits

- One query thread. This measures latency under writes, not query concurrency.
- One data size (100M rows) and one write rate (10,000 rows/s).
- ClickHouse is tested with `FINAL` and `do_not_merge_across_partitions_select_final=1` (the table is partitioned by month).
  Other ways to read current state in ClickHouse (e.g. `argMax` rewrites, materialized views, parallel replicas)
  are not measured here. See the ClickHouse [ReplacingMergeTree guide](https://clickhouse.com/docs/guides/replacing-merge-tree).
- The StarRocks MVs are refreshed manually in a loop; scheduled or automatic refresh is not measured.
- Default service settings on both sides, apart from the ones listed above.

## Results (2026-12-16, StarRocks 26.3.1-ee, ClickHouse 26.8)

Median of three 135-second runs per engine. Per-run numbers are in `results/raw/rt.jsonl`,
medians in `results/summary.json`.

**Query latency under ~9,900 rows/s of upserts** (server-side ms)

| Query | StarRocks raw table | StarRocks incremental MV | ClickHouse `FINAL` |
|---|---|---|---|
| QS p50 | 95 | 37 | 208 |
| QS p95 | 134 | 45 | 304 |
| QM p50 | 127 | 38 | 533 |
| QM p95 | 175 | 45 | 794 |

Queries with no server-side time are left out and counted in `summary.json` (`server_ms_missing`):
73 of 463 StarRocks QM raw-table queries had no query profile; every other query had one.
Client-side (end-to-end, including ~20 ms network round trip and result transfer) p95, all queries counted:
QS 298 / 215 / 502 ms, QM 187 / 63 / 878 ms.

**Freshness** (time from sending a canary row to seeing it in a query, ms)

| Where | p50 | p95 |
|---|---|---|
| ClickHouse table | 622 | 1,021 |
| StarRocks primary-key table | 841 | 1,166 |
| StarRocks MV for QS (single table) | 1,447 | 2,329 |
| StarRocks MV for QM (two joins) | 1,479 | 2,385 |

One incremental refresh took about 1.0 s (p50) for either MV.

Observations

- Reading current state from the StarRocks primary-key table was 2.2x (QS) to 4.2x (QM) faster than
  ClickHouse `FINAL` at p50, and 2.3x to 4.5x at p95.
- The incremental MVs answered in 37 to 45 ms: at p50, QS is 5.6x and QM is 14x faster than `FINAL`.
- ClickHouse made new rows visible sooner: 0.6 s vs 0.8 s at p50, 1.0 s vs 1.2 s at p95.
- Both MVs stayed within about 2.4 s of the latest write at p95.

## License

Apache License 2.0. See [LICENSE](LICENSE).
