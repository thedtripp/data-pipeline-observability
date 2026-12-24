# Data Pipeline Observability

**Independent project, built December 2026. All data is simulated.** Not
affiliated with, or built for, any employer.

A deterministic simulator of a streaming + batch data pipeline (partitioned
event topics, stream processors, warehouse tables and an hourly batch DAG),
watched by a from-scratch observability stack: Prometheus-style
instrumentation, ingestion with per-metric label-cardinality caps, tiered
ring-buffer storage, a PromQL-subset query engine, threshold alerting, and a
static dashboard with golden signals, a pipeline topology view and an incident
timeline.

* **Live dashboard: https://thedtripp.github.io/data-pipeline-observability/**.
  The guide to reading it, with a six-stop tour of the day, is
  [docs/dashboard.md](docs/dashboard.md).
* Querying the data (PromQL subset, CLI, HTTP API, recipes):
  [docs/query-language.md](docs/query-language.md).
* Worked incident: [docs/incident.md](docs/incident.md). A producer schema
  change silently drops 40% of user updates. Every table stays "fresh", and
  the row-count check is what catches it.

![Golden signals during the schema-change incident](docs/screenshots/golden-signals.png)

## The problem

Most data pipelines look the same at any scale: producers publish events to a
partitioned log, stream jobs land them in warehouse tables, and scheduled
batch jobs build aggregates, features and dashboards from those tables. The
people downstream don't ask "is the service up?". They ask **"is the data I'm
looking at fresh, complete and correct?"** That fails in ways a request/response
service doesn't:

* **Lag is per partition.** One hot key can stall one partition while the
  other seven are fine. The table's watermark is the slowest partition's, so
  the whole table goes stale.
* **Staleness cascades.** A batch job can't build an hour until every input has
  it. One late raw table delays every table built from it, and nothing else.
* **"Fresh" isn't "correct".** An event a job can't parse is dead-lettered,
  and the job keeps moving. The watermark advances, and the table looks fresh
  while missing rows. Only a completeness check against the producers' own
  counts notices.
* **Data arrives late.** A mobile client uploading a day-old offline queue
  changes hours that were already built and published.
* **The scheduler is shared.** A backfill launched at the wrong priority
  starves every scheduled job and breaks freshness everywhere.

The four golden signals, as this adapter defines them:

| Signal | What it measures | Query |
|---|---|---|
| Throughput | events published vs processed per second | `sum(rate(pipeline_events_produced_total[5m]))` vs `..._consumed_total` |
| Latency | data freshness: the worst table's watermark age as a share of its target | `max(pipeline_table_freshness_seconds / pipeline_table_freshness_slo_seconds)` |
| Saturation | processed / capacity per stream job, and batch worker slots busy | `max by (job) (pipeline_processor_utilization_ratio)` |
| Errors | dead-lettered events / all events, and failed batch attempts / all attempts | `sum(rate(pipeline_events_failed_total[5m])) / (failed + consumed)` |

Latency is **freshness**, not request latency: for a pipeline, "how slow" means
"how old is the newest complete data a reader can see".

## Architecture

```mermaid
flowchart LR
  subgraph adapter["adapter (this repo's domain code)"]
    SIM["sim/pipeline.py<br/>4 topics x 8 partitions<br/>stream jobs, DLQ, warehouse<br/>quality checks, late data"]
    BATCH["sim/batch.py<br/>5-job hourly DAG<br/>4 worker slots, retries"]
    SC["sim/scenarios.py<br/>load profile + fault timelines"]
    AD["adapter/<br/>metric budgets, panels,<br/>alert rules, topology view"]
  end
  subgraph core["core/ (vendored factory core, version pinned)"]
    REG["metrics.py<br/>Counter / Gauge / Histogram"]
    ING["ingest.py<br/>cardinality caps,<br/>drop counters"]
    TSDB["tsdb.py<br/>raw 10s / 1m / 1h<br/>ring buffers"]
    Q["promql.py<br/>parser + range evaluator"]
    AL["alerts.py<br/>for-duration rules"]
    EX["export.py + dashboard/<br/>static site"]
    API["server.py<br/>/api/v1/query_range, /metrics"]
  end
  SC --> SIM
  BATCH --> SIM
  SIM --> REG -- "scrape every 10 s" --> ING --> TSDB --> Q
  AD --> Q
  Q --> AL --> EX
  Q --> EX
  Q --> API
```

The simulator steps every 10 s of simulated time. After each step its
registry is scraped into the ingestor, like a Prometheus scrape of the
pipeline's own exporters. Everything after that point is the generic factory
core, the same code that runs the
[GPU fleet project](https://github.com/thedtripp/gpu-fleet-observability).

### Streaming layer (`sim/pipeline.py`)

| Topic | Events/s at peak | Read by | Per-partition capacity | Writes |
|---|---|---|---|---|
| `page_views` | ~1,000 | `sessionizer` | 200/s | `raw.sessions` |
| `orders` | ~70 | `order_enricher` | 14/s | `raw.orders` |
| `payments` | ~57 | `payment_ledger` | 12/s | `raw.payments` |
| `user_updates` | ~23 | `user_sync` | 5/s | `dim.users` |

* Traffic follows a consumer-app daily curve: quiet overnight, peaking in the
  evening at about 2.5x the overnight low.
* Each topic has 8 partitions with slightly uneven key shares. Each stream job
  processes each partition at a fixed capacity. What it can't process waits,
  and **consumer lag** is the age of the oldest waiting event in a partition.
* Jobs commit to their table once a minute. A table's **watermark** is the
  minimum across its partitions of "everything before this time has landed";
  **freshness** is now minus the watermark. Target: 10 minutes for raw tables.
* **Completeness** of an hourly partition is rows landed divided by the
  producers' own audit count of events sent in that hour.

### Batch layer (`sim/batch.py`)

```
raw.sessions ─┬─> agg.sessions_hourly ───────────────────┐
              └─> agg.active_users_hourly <── dim.users   ├─> ml.user_features
raw.orders ───┬─> agg.revenue_hourly ──────────────────────┤
raw.payments ─┘                                            └─> mart.exec_dashboard  (also reads active_users)
```

* Five hourly jobs on a scheduler with 4 worker slots. A run for an hour is
  created 10 minutes after the hour closes, waits until every input has that
  hour, then queues for a slot. Runs take about 4 to 12 minutes.
* 1% of attempts fail transiently. A failed attempt retries after 5 minutes,
  at most 3 attempts in all.
* A derived table's watermark is the end of the first hour it hasn't built, so
  one stuck partition holds the table back. Target: 2 hours.
* Priority: scheduled runs first, then reprocessing, then a backfill once it
  has been marked low priority. A backfill launched at normal priority
  competes with scheduled runs, which is the `backfill` fault.

### Data faults

* **Dead-letter queue.** An event a stream job can't parse goes to a
  dead-letter queue instead of the table: a 0.002% background rate of
  malformed events, plus whatever a fault adds. After a fix is deployed, the
  queue is replayed into the table and the batch runs built on the affected
  hours run again.
* **Row-count check.** Each raw table's newest fully processed hour must have
  at least 99% of the producers' audit count.
* **Quality gate.** A batch run refuses to build from an input hour that fails
  that check, so missing rows don't spread downstream. The run fails, retries,
  and the derived table goes stale instead of wrong.
* **Late data.** An event whose hour is already behind the table's watermark
  lands late. Every built partition downstream of that hour is marked outdated
  and rebuilt by a reprocess run, below scheduled priority.

### Metrics (`sim/pipeline.py` definitions, `adapter/__init__.py` budgets)

Series counts are for the 24 h incident run.

| Metric | Type | Labels | Series |
|---|---|---|---|
| `pipeline_events_produced_total` | counter | topic | 4 |
| `pipeline_events_consumed_total`, `pipeline_consumer_lag_events`, `pipeline_processor_utilization_ratio` | counter / gauge | job | 4 each |
| `pipeline_events_failed_total` | counter | job, reason (`malformed`, `schema_mismatch`) | 8 |
| `pipeline_consumer_lag_seconds` | gauge | job, partition | 32, cap 256 |
| `pipeline_rows_written_total`, `pipeline_table_freshness_seconds`, `pipeline_table_freshness_slo_seconds` | counter / gauge | table | 9 each |
| `pipeline_table_partition_completeness_ratio` | gauge | table (raw) | 4 |
| `pipeline_quality_check_passing`, `pipeline_quality_check_failures_total` | gauge / counter | table, check | 4 each |
| `pipeline_late_events_total` | counter | topic | 4 |
| `pipeline_batch_runs_total` | counter | job, kind, outcome | 31 (pre-initialized at 0 so the first failure shows up in `increase()`) |
| `pipeline_partition_delay_seconds` | histogram | table | 5 x (9 buckets + sum + count) |
| `pipeline_scheduler_queued_runs`, `pipeline_scheduler_oldest_queued_seconds` | gauge | kind | 2 each |
| `pipeline_scheduler_slots_busy`, `pipeline_scheduler_slots_total` | gauge | | 1 each |
| `pipeline_batch_run_duration_seconds` | gauge | **run** | unbounded. **Cap 200**: the deliberate cardinality-cap demo |

The per-run metric is the classic mistake: a run id as a label, so every batch
attempt creates a series that is never written again. A normal day makes about
115 of them and stays under budget. On the incident day the backfill and
reprocessing push it past 200 at 21:35. From then on the ingestor drops new
run series and counts them in
`factory_ingest_dropped_samples_total{metric="pipeline_batch_run_duration_seconds"}`,
the `CardinalityCapTripped` alert fires, and existing series keep flowing.

### Scenarios and the alerts each one must trip

Checked by `tests/test_pipeline.py` at seed 42; `normal` is also checked at
seeds 1, 2 and 3. The fault scenarios are 6 h long, `normal` and `incident`
24 h.

| Scenario | Fault | Must fire (and nothing else) |
|---|---|---|
| `normal` | none, 24 h of daily traffic | nothing |
| `traffic_spike` | 2.2x traffic for an hour | `ConsumerLagHigh` on every job, `FreshnessSLOBreached` on every raw table |
| `hot_partition` | a hot key sends 45% of `page_views` to one partition for an hour | `ConsumerLagHigh{job="sessionizer"}` (one partition only), `FreshnessSLOBreached` on `raw.sessions` and the four tables built from it; the revenue path stays fresh |
| `bad_deploy` | `order_enricher` runs at 35% speed until rolled back | `ConsumerLagHigh{job="order_enricher"}`, `FreshnessSLOBreached{table="raw.orders"}` |
| `backfill` | a 7-day backfill (168 runs) launched at normal priority, moved to low priority 90 min later | `SchedulerBacklogged`, `FreshnessSLOBreached` on all five derived tables |
| `schema_change` | a producer ships a new `user_updates` schema; `user_sync` dead-letters 40% of events until fixed | `DeadLetterRateHigh{job="user_sync"}`, `QualityCheckFailing{table="dim.users"}`, `BatchRunFailed` and `FreshnessSLOBreached` on the tables built from `dim.users` |
| `late_data` | a mobile client flushes buffered `page_views`, 8% arriving 1 to 3 h late | `LateDataArriving{topic="page_views"}` only: about 100 reprocess runs fix the outdated partitions without breaching freshness |
| `incident` | 24 h with a hot partition, the schema change, a backfill and late data (the dashboard) | 13 domain alerts, plus `CardinalityCapTripped`; see [docs/incident.md](docs/incident.md) |

Alert rules (`adapter/__init__.py`):

| Rule | Fires when | For | Severity |
|---|---|---|---|
| `ConsumerLagHigh` | a job's worst partition is > 2 min behind | 5 m | warning |
| `FreshnessSLOBreached` | a table's freshness > 100% of its target | 5 m | critical |
| `SchedulerBacklogged` | the oldest ready scheduled run has waited > 15 min for a slot | 10 m | warning |
| `BatchRunFailed` | a job gave up on a partition after 3 attempts (in the last hour) | | critical |
| `QualityCheckFailing` | a raw table's newest complete hour is missing > 1% of its rows | 5 m | warning |
| `DeadLetterRateHigh` | > 1% of a stream job's events dead-lettered | 5 m | critical |
| `LateDataArriving` | > 1 late event/s on a topic | 10 m | warning |
| `CardinalityCapTripped` | any sample dropped by a cardinality cap | | warning |

## Measured numbers

Measured on a 4-vCPU Intel Xeon @ 2.10 GHz cloud container, single-threaded
CPython 3.13, in three consecutive runs of `python run.py bench`. Every build
re-measures these and prints them on the dashboard.

| What | Result |
|---|---|
| Simulated | 24 h, 32 partitions, 9 tables, 5 batch jobs, 8,641 scrapes at 10 s |
| Samples ingested (incident run) | 2.26 M (31 K dropped by the cardinality cap) |
| Stored series | 394 |
| Points held across all tiers | 2.67 M (~43 MB at 16 B/point) |
| End-to-end (simulate + scrape + ingest + store) | 5.6 to 5.9 s wall, 380 to 410 K samples/s |
| Ingestion + storage only | 0.85 to 0.97 M samples/s |
| Query latency, 24 h range at 60 s step (155 queries: every panel and alert) | p50 3.2 to 3.7 ms, **p99 33 to 40 ms** |
| Query latency, last hour at 10 s step (raw tier) | p50 0.9 to 1.1 ms, **p99 16 to 17 ms** |

**Latency budget:** p99 under 100 ms for a full-day dashboard query and under
25 ms for a last-hour raw query. Both are met with margin.

## Tradeoffs

* **Freshness from the watermark, not from the newest row.** "Newest row
  landed" looks fine while one partition is an hour behind. The watermark is
  the minimum across partitions, which is what a reader needs: everything
  before it is there. The cost is that one slow partition pages for the whole
  table. That is intended: the data really is incomplete.
* **Completeness needs a second source of truth.** A table can't tell you
  what's missing from it. Here the producers keep an audit count per hour. In
  real systems that is a producer-side counter, a source-database row count,
  or a reconciliation job. Without one, the schema-change incident is
  invisible (see [docs/incident.md](docs/incident.md)).
* **Stale beats wrong.** The quality gate fails batch runs rather than build on
  an incomplete hour, so a data problem becomes a freshness alert downstream
  instead of quietly wrong numbers on the executive dashboard. The price is
  that one bad input stops everything built from it.
* **Reprocess below scheduled priority.** Late data and replays rebuild old
  partitions, but never ahead of the current hour's runs, so a burst of late
  data can't break freshness. The price is that corrected numbers can take
  longer to appear.
* **Storage tiers.** Raw 10 s for 7 days, 1 min for 30 days, 1 h for 13 months,
  each a fixed ring buffer, so memory per series is bounded. Rollups are
  computed on write: no compaction job, at the cost of 3 appends per sample.
  Gauge rollups keep the mean, so a spike shorter than the bucket is smoothed
  out of the coarser tiers. Counter rollups keep the last value, so `rate()`
  still works on any tier.
* **Compression.** None: 16 bytes per point. A Gorilla-style delta-of-delta /
  XOR encoding would cut that by roughly 10x and is the obvious next step for
  real data.
* **Cardinality.** Budgets are per metric, counted in distinct label sets.
  Over budget, *new* series are dropped and counted. A series that is still
  being scraped is never evicted, because silently breaking a dashboard that
  already works is worse than refusing a new series. One with no samples for an
  hour stops counting against the budget, and its history stays queryable.
  Per-run data belongs in logs or a run table, not
  in metric labels.
* **Query engine.** A PromQL subset: selectors and matchers, `rate`,
  `increase`, `*_over_time`, `histogram_quantile`, aggregations with `by`, and
  arithmetic. `rate()` handles counter resets but doesn't extrapolate to the
  window edges. Vector matching is exact-label only. Missing data and 0/0 are
  gaps, never zero.
* **Not modelled.** Exactly-once delivery, consumer rebalancing, schema
  registries, warehouse query cost and cross-region replication. Each would
  add metrics but not change the shape of the stack.

## Simulated vs real

| Simulated | Real (code that would run unchanged against real data) |
|---|---|
| Topics, partitions, traffic, stream jobs, tables, batch DAG, faults | Instrumentation types and Prometheus text exposition (`/metrics`) |
| The fault patterns are real ones (hot keys, schema drift, late mobile uploads, priority mistakes); their sizes are invented | Ingestion, cardinality caps, tiered storage, query engine, alert evaluation |
| Volumes are tuned so a normal day sits at about 60% utilization at peak | Dashboard, static export, query API |

The simulator models the behaviour of systems like Kafka, Flink and Airflow,
but doesn't use or talk to any of them, and isn't calibrated against any real
pipeline's telemetry. The numbers above say nothing about real pipelines.
What the project shows is the pipeline and the reasoning.

## Run it

Python 3.10+, standard library only. No installs.

```bash
python run.py build                 # simulate the incident day, measure, write site/
python -m http.server -d site       # open http://localhost:8000
python run.py serve                 # same, plus the query API on :8000
python run.py alerts                # every scenario and the alerts it fires
python run.py bench                 # measured numbers as JSON
python run.py simulate --scenario schema_change
python run.py query 'max by (partition) (pipeline_consumer_lag_seconds{job="sessionizer"})' --scenario hot_partition
python -m unittest discover -s tests -v   # 38 tests, ~35 s
```

Query API (with `serve`):

```bash
curl -g 'localhost:8000/api/v1/query_range?query=max(pipeline_table_freshness_seconds)&start=0&end=86400&step=600'
curl localhost:8000/api/v1/alerts
curl localhost:8000/metrics
```

## Where the keywords are evidenced

| Claim | Evidence |
|---|---|
| Streaming | `sim/pipeline.py`: partitioned topics, per-partition consumer lag, capacity and backlog, minute commits, watermarks |
| Batch orchestration | `sim/batch.py` and `Pipeline._schedule`: hourly DAG with input dependencies, worker slots, retries, priorities, backfill and reprocessing |
| Data quality | row-count check against producer audit counts, quality gate, dead-letter queue and replay, `schema_change` scenario |
| Freshness SLOs | per-table freshness targets, `FreshnessSLOBreached`, cascade tests in `tests/test_pipeline.py` |
| Late data | late-event detection, outdated-partition tracking, reprocess runs, `late_data` scenario |
| Prometheus-style metrics | `core/factory_core/metrics.py` (exposition format, cumulative histograms), `promql.py` (`histogram_quantile`, `rate` with resets) |
| Observability pipeline | `ingest.py`, `tsdb.py`, `alerts.py`, `export.py`; measured numbers above |
| Incident response | `docs/incident.md`, the `incident` scenario and its tests |

Not claimed: Kafka, Flink, Spark, Airflow or any real warehouse. The simulator
borrows their concepts (partitions, watermarks, DAG runs, backfills), but
nothing here runs on or talks to them.

## Layout

```
core/        vendored factory core (core/VERSION pins it)
adapter/     metric budgets, golden-signal panels, alert rules, topology view
sim/         streaming, warehouse and batch model; fault scenarios
tests/       golden-output, determinism and fault-injection tests (+ core tests)
docs/        dashboard guide, query reference, incident write-up, screenshots
run.py       CLI
```

Generated from the observability project factory (core v0.3.0).
