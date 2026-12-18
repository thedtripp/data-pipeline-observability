# Data Pipeline Observability

**Independent project, built December 2026. All data is simulated.** Not
affiliated with, or built for, any employer.

A deterministic simulator of a data pipeline, watched by a from-scratch
observability stack: Prometheus-style instrumentation, ingestion with
per-metric label-cardinality caps, tiered storage, a PromQL-subset query
engine, threshold alerting and a static dashboard.

> **Work in progress.** This stage simulates the streaming layer, the
> warehouse tables it writes, and hourly batch jobs that build derived tables
> from them. Data-quality faults and a full incident day come next.

## What's simulated so far

| Topic | Events/s at peak | Read by | Per-partition capacity |
|---|---|---|---|
| `page_views` | ~1,000 | `sessionizer` | 200/s |
| `orders` | ~70 | `order_enricher` | 14/s |
| `payments` | ~57 | `payment_ledger` | 12/s |
| `user_updates` | ~23 | `user_sync` | 5/s |

Each topic has 8 partitions. Each stream job processes every partition at a
fixed capacity. What it can't process waits, and **consumer lag** is the age
of the oldest waiting event, per partition.

Each stream job writes into a warehouse table partitioned by event hour
(`raw.sessions`, `raw.orders`, `raw.payments`, `dim.users`), committing once
a minute.

* **Freshness** is the age of the table's committed watermark: the point in
  time before which everything has landed. The watermark is the minimum
  across the job's partitions, so one slow partition makes the whole table
  stale. Target: 10 minutes.
* **Completeness** of an hourly partition is rows landed divided by the
  producers' own audit count of events sent in that hour.

Five hourly batch jobs build derived tables on a scheduler with 4 worker slots:

```
raw.sessions ─┬─> agg.sessions_hourly ───────────────────┐
              └─> agg.active_users_hourly <── dim.users   ├─> ml.user_features
raw.orders ───┬─> agg.revenue_hourly ──────────────────────┤
raw.payments ─┘                                            └─> mart.exec_dashboard  (also reads active_users)
```

A run for an hour starts 10 minutes after the hour closes, waits until every
input has that hour, then queues for a slot. Failed attempts retry twice. A
derived table's freshness target is 2 hours, so a late input delays
everything downstream of it, and only that.

| Signal | Query |
|---|---|
| Throughput | `sum(rate(pipeline_events_produced_total[5m]))` vs `..._consumed_total` |
| Latency | `max(pipeline_table_freshness_seconds / pipeline_table_freshness_slo_seconds)`: worst table's freshness as a share of its target |
| Saturation | `max by (job) (pipeline_processor_utilization_ratio)`, and batch slots busy / total |
| Errors | dead-lettered events / all processed events, and failed batch attempts / all attempts |

| Scenario | Fault | Must fire |
|---|---|---|
| `normal` | none, 24 h of daily traffic | nothing |
| `traffic_spike` | 2.2x traffic for an hour | `ConsumerLagHigh` on every job, `FreshnessSLOBreached` on every table |
| `hot_partition` | a hot key sends 45% of `page_views` to one partition for an hour | `ConsumerLagHigh{job="sessionizer"}` (one partition only), `FreshnessSLOBreached` on `raw.sessions` and the four tables built from it; the revenue path stays fresh |
| `bad_deploy` | `order_enricher` runs at 35% speed until rolled back | `ConsumerLagHigh{job="order_enricher"}`, `FreshnessSLOBreached{table="raw.orders"}` |
| `backfill` | a 7-day backfill (168 runs) launched at normal priority, moved to low priority 90 min later | `SchedulerBacklogged`, `FreshnessSLOBreached` on all five derived tables |

## Run it

Python 3.10+, standard library only.

```bash
python run.py build                 # simulate, measure, write site/
python -m http.server -d site       # open http://localhost:8000
python run.py alerts                # every scenario and the alerts it fires
python run.py query 'max by (job) (pipeline_consumer_lag_seconds)' --scenario hot_partition
python -m unittest discover -s tests
```

Built from the observability project factory (core v0.2.1, vendored in `core/`).
