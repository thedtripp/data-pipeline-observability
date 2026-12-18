# Querying the data: PromQL subset, CLI and HTTP API

Every chart and alert on the dashboard is a query in a small subset of PromQL,
evaluated by [`core/factory_core/promql.py`](../core/factory_core/promql.py).
You can run the same queries yourself from the command line or over HTTP.

## Three ways to run a query

**CLI** (simulates the scenario, then evaluates):

```bash
python run.py query 'max by (table) (pipeline_table_freshness_seconds)' --scenario incident
python run.py query 'max by (partition) (pipeline_consumer_lag_seconds{job="sessionizer"})' --scenario hot_partition --step 300
```

Flags: `--scenario` (default `incident`; see `python run.py alerts` for the
list), `--seed` (default 42), `--hours` (shorten the run), `--step` (seconds
between points, default 600). Prints the storage tier used, and min/mean/max
for each series.

**HTTP API** (`python run.py serve` simulates once, then answers on
`127.0.0.1:8000`):

| Endpoint | Returns |
|---|---|
| `GET /api/v1/query_range?query=&start=&end=&step=` | `{"status": "success", "data": {timestamps, tier, series: [{labels, values}], took_ms}}`. Times are seconds since the start of the run. `start` defaults to 0, `end` to the run end, `step` to 60. |
| `GET /api/v1/golden?step=` | All four golden-signal panels with their queries and results |
| `GET /api/v1/alerts` | Firing intervals for every alert rule |
| `GET /api/v1/series` | Store statistics (series count, points held per tier) |
| `GET /metrics` | Prometheus text exposition of the simulator's final state |
| `GET /` | The dashboard |

```bash
# dead-letter rate by job and reason during the schema change (13:00 to 16:00)
curl -g 'localhost:8000/api/v1/query_range?query=sum%20by%20(job,reason)%20(rate(pipeline_events_failed_total[5m]))&start=46800&end=57600&step=60'
```

Use `curl -g`, or curl will try to expand the `[5m]` as a URL pattern, and
encode spaces as `%20`. A bad query returns HTTP 400 with
`{"status": "error", "error": "..."}`.

**Python:**

```python
from factory_core.promql import query_range
res = query_range(run.tsdb, 'max(pipeline_table_freshness_seconds)', 0, 86400, 300)
```

## What the language supports

```
selector    metric{label="v", label!="v", label=~"re", label!~"re"}
range       metric[15m]                    durations: s m h d
functions   rate  increase  avg_over_time  max_over_time   (take a range)
            histogram_quantile(φ, v)   clamp_min(v, s)   clamp_max(v, s)
aggregate   sum  avg  max  min  count      with "by (labels)" before or after
arithmetic  + - * /  and parentheses, between vectors and/or numbers
```

Where it behaves like Prometheus:

* Regex matchers are anchored: `table=~"agg[.].*"` means the whole value. Use
  `[.]` for a literal dot.
* `rate`/`increase` handle counter resets (a drop is read as a restart).
* `histogram_quantile` interpolates linearly inside a bucket, the same way
  Prometheus does. Use it on `sum by (le) (rate(..._bucket[w]))`.
* A missing label matches as the empty string.

Where it's simpler (deliberately; see the README's Tradeoffs section):

* **No extrapolation** in `rate`/`increase` to the edges of the window. Over a
  full window the difference is small.
* **Vector-to-vector arithmetic matches only on identical label sets.** There
  is no `on()`, `ignoring()` or `group_left`. That's why freshness and its
  target are two metrics with the same `table` label: they divide directly.
  Otherwise, aggregate both sides to the same labels first, as the per-job
  dead-letter ratio does.
* **Missing data is a gap (`null`), never 0.** Division by zero is also a gap,
  not `Inf`/`NaN`. That's why the batch failure ratio has a gap while no
  scheduled run finishes.
* An instant selector uses the latest sample within the last 5 minutes.
* No `without`, `offset`, `topk`, comparison operators or `bool`. Thresholds
  live in alert rules instead (`expr`, `op`, `threshold`, `for`).

## Which resolution you get

Storage keeps three tiers: raw 10 s for 7 days, 1 m for 30 days, 1 h for
395 days. A query reads the coarsest tier whose resolution is at or below
`step` and whose retention still covers `start`. So `step=60` over a day reads
the 1 m tier, and `step=10` reads raw data. The `tier` field in the response
says which tier answered. Gauges roll up to the mean of each bucket, and
counters to the last value, so `rate` stays correct on rolled-up data.

## Recipes

Every one of these runs against the simulator. Metric names and labels are
listed in the README's
[Metrics](../README.md#metrics-simpipelinepy-definitions-adapter__init__py-budgets)
section.

```promql
# Golden signals, exactly as the dashboard computes them
sum(rate(pipeline_events_produced_total[5m]))
sum(rate(pipeline_events_consumed_total[5m]))
max(pipeline_table_freshness_seconds / pipeline_table_freshness_slo_seconds)
max by (job) (pipeline_processor_utilization_ratio)
sum(pipeline_scheduler_slots_busy) / sum(pipeline_scheduler_slots_total)
sum(rate(pipeline_events_failed_total[5m])) / (sum(rate(pipeline_events_failed_total[5m])) + sum(rate(pipeline_events_consumed_total[5m])))
sum(increase(pipeline_batch_runs_total{kind="scheduled",outcome!="success"}[1h])) / sum(increase(pipeline_batch_runs_total{kind="scheduled"}[1h]))

# Which partition is behind, and how many events are waiting per job?
max by (partition) (pipeline_consumer_lag_seconds{job="sessionizer"})
sum by (job) (pipeline_consumer_lag_events)

# Every table's freshness as a share of its own target (over 1 = stale)
pipeline_table_freshness_seconds / pipeline_table_freshness_slo_seconds

# How old are the aggregate tables, in minutes? (regex matcher)
max by (table) (pipeline_table_freshness_seconds{table=~"agg[.].*"}) / 60

# Is the data all there?
min by (table) (pipeline_table_partition_completeness_ratio)
sum by (table) (increase(pipeline_rows_written_total[1h]))

# Why are events failing, and which batch jobs are failing?
sum by (job, reason) (rate(pipeline_events_failed_total[5m]))
sum by (job, outcome) (increase(pipeline_batch_runs_total{kind="scheduled"}[1h]))

# How long after an hour closes are its derived partitions built? (p99, seconds)
histogram_quantile(0.99, sum by (le) (rate(pipeline_partition_delay_seconds_bucket[2h])))

# Scheduler: what's queued, and how much reprocessing is late data causing?
sum by (kind) (pipeline_scheduler_queued_runs)
sum by (topic) (rate(pipeline_late_events_total[15m]))
sum(rate(pipeline_batch_runs_total{kind="reprocess"}[1h])) * 3600

# The pipeline watching itself
factory_tsdb_series
count(pipeline_batch_run_duration_seconds)
sum by (metric) (rate(factory_ingest_dropped_samples_total[5m])) * 60
```

## Adding a panel or alert

Panels and alert rules are plain data in
[`adapter/__init__.py`](../adapter/__init__.py):

```python
Panel("lag_by_job", "Worst consumer lag by stream job", "breakdown", "seconds", [
    Query("{job}", "max by (job) (pipeline_consumer_lag_seconds)"),
], references=[{"label": "lag alert", "value": 120}]),

AlertRule("ConsumerLagHigh", "max by (job) (pipeline_consumer_lag_seconds)", ">", 120, 5 * 60,
          "warning", "A stream job is more than 2 min behind for 5 m", "latency", "seconds"),
```

A query label can use `{label}` to take a value from each series, such as
`"{job}"`. After a change, run `python run.py alerts` to see what fires in
each scenario, and `python -m unittest discover -s tests` to check that the
normal day stays quiet and every fault scenario still trips exactly its
alerts.
