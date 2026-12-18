# Data Pipeline Observability

**Independent project, built December 2026. All data is simulated.** Not
affiliated with, or built for, any employer.

A deterministic simulator of a data pipeline, watched by a from-scratch
observability stack: Prometheus-style instrumentation, ingestion with
per-metric label-cardinality caps, tiered storage, a PromQL-subset query
engine, threshold alerting and a static dashboard.

> **Work in progress.** This stage simulates the streaming layer: four
> partitioned topics (Kafka-style) and the stream jobs that read them.
> Warehouse tables, a batch scheduler and data-quality faults come next.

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

| Signal | Query |
|---|---|
| Throughput | `sum(rate(pipeline_events_produced_total[5m]))` vs `..._consumed_total` |
| Latency | `max(pipeline_consumer_lag_seconds)` (target: under 2 min) |
| Saturation | `max by (job) (pipeline_processor_utilization_ratio)` |
| Errors | dead-lettered events / all processed events |

| Scenario | Fault | Must fire |
|---|---|---|
| `normal` | none, 24 h of daily traffic | nothing |
| `traffic_spike` | 2.2x traffic for an hour | `ConsumerLagHigh` on every job |
| `hot_partition` | a hot key sends 32% of `page_views` to one partition | `ConsumerLagHigh{job="sessionizer"}`, one partition only |
| `bad_deploy` | `order_enricher` runs at 35% speed until rolled back | `ConsumerLagHigh{job="order_enricher"}` |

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
