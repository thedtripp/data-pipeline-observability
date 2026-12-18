# Reading the dashboard

Live: **https://thedtripp.github.io/data-pipeline-observability/**

The page replays one simulated 24-hour day (the `incident` scenario, seed 42)
of a data pipeline: 4 event topics of 8 partitions each, 4 stream jobs writing
4 raw warehouse tables, and 5 hourly batch jobs building derived tables from
them. Everything on it is computed at build time by the code in this repo, from
the simulator's metrics, through ingestion and storage, to PromQL-subset
queries and alert evaluation. The page itself is static: one `data.json` plus
vanilla JS and SVG, with no backend.

All data is simulated. See [Simulated vs real](../README.md#simulated-vs-real).

![Golden signals](screenshots/golden-signals.png)

## The one control that matters: the time cursor

Every part of the page shows the pipeline **at one moment**, the time cursor.

* **Drag the slider** in the sticky bar, or **click any chart**, to move it.
* **Play** steps through the day in 5-minute jumps.
* **Click a timeline row** to jump to that event.
* The URL keeps the cursor as `#t=<seconds since midnight>`, so any moment can
  be shared as a link (see the [tour](#a-six-stop-tour) below).

On first load, the cursor sits 10 minutes after the first critical alert
(09:35, during the hot partition), so the page opens on something happening.

## Top of the page

* **Provenance line.** Scenario, seed, scrape interval, build date and core
  version. The same inputs always produce the same page.
* **Alert banner.** The alerts firing at the cursor, critical first. Hover a
  chip for the rule's summary. Green "No alerts firing" means a quiet moment.
* **Headline numbers.** Totals for the whole day: events produced, rows
  written to the warehouse, and successful batch runs (backfill included).

## Golden signals

The four standard signals, given a data-pipeline meaning:

| Chart | Read it as | Alerts drawn on it |
|---|---|---|
| **Event throughput** | Events published to all topics vs events the stream jobs processed, per second. Produced above processed means a backlog is building; processed above produced afterwards is the backlog draining. | — |
| **Data freshness vs SLO** | How old each table's newest complete data is, as a share of its target (10 min for raw tables, 2 h for derived). *Worst table* above 100% means someone is reading stale data. The sawtooth is normal: derived tables age for an hour, then drop when the next hour is built. | ConsumerLagHigh, FreshnessSLOBreached |
| **Processor and scheduler utilization** | Processed / capacity for each stream job, and the share of the 4 batch worker slots in use. Slots spike every hour as the hourly runs start; a flat line at 100% means runs are queueing. | SchedulerBacklogged |
| **Error ratios** | Events sent to the dead-letter queue / all events processed, and failed batch attempts / all attempts over the last hour. | DeadLetterRateHigh, BatchRunFailed, QualityCheckFailing |

How to read the marks:

* **Shaded bands** are intervals when an alert on that chart was firing.
  Red is critical, amber is warning.
* **Dashed horizontal lines** are alert thresholds.
* **Gaps** in a line mean there was no data, never zero. The batch failure
  ratio is a gap until 01:15, before the first hourly runs finish, and again
  from 17:30 to 18:40: during the backfill no scheduled run finished at all, so
  there is nothing to divide by. The bump right after 01:15 is one transient
  failure among the day's first few runs.
* Hover a chart for exact values. **Table view** under each chart gives the
  same numbers every 30 minutes, for screen readers or copying.

## Topology

Three rows of boxes, one box per stream job or table:

* **Stream jobs.** One cell per topic partition (8 per job).
* **Raw tables** and **derived tables.** One cell per hourly partition, for
  the last 8 hours, oldest first. The last cell is the hour still open; for a
  derived table it is blank, because that hour can't be built yet.

The buttons choose what colour means:

* **Behind vs SLO** (orange). For a partition of a stream job, its consumer lag
  as a share of the 2-minute lag target. For a table's open hour, the table's
  freshness as a share of its target; for a closed hour still missing rows,
  how long it has been missing them. **▲** marks a cell at or above 100%.
* **Completeness** (blue). For a raw table, rows landed / rows the producers
  reported sending for that hour. For a derived table, dark means built and
  light means not built yet.

A chip on a box's top edge shows when it isn't healthy: ▲ **Lagging**
(a partition more than 2 minutes behind), ⊘ **Stale** (freshness over target),
⊘ **Rows missing** (the row-count check is failing) or ✕ **Failing** (a batch
job gave up on a partition). **Hover a cell** for its partition, values and
status. Hovering an hourly partition highlights the same hour in every table,
which shows how one bad hour flows down the DAG. The topology is snapshotted
every 5 minutes, so it moves in 5-minute steps.

![Topology during the hot partition](screenshots/topology-hot-partition.png)

![Topology during the schema change, in Completeness mode](screenshots/topology-schema-change.png)

## Incident timeline

Every injected fault, its effects, the mitigations, and every alert that fired,
in time order. Each alert row gives how long it fired and its peak value. The
row nearest before the cursor is highlighted. The timeline mixes **causes**
(fault, load, mitigation, recovery, written by the scenario) with **evidence**
(alerts and batch give-ups, computed by the pipeline). It never shows a cause
the pipeline didn't surface on its own.

## Breakdowns

Small charts that answer "which one?" once a golden signal moves:

| Chart | Answers |
|---|---|
| Worst consumer lag by stream job | Which job is behind, against the 2-minute alert line |
| Table freshness | How old each table is, in time rather than as a share of target |
| Last hour's partition completeness | Which raw table is missing rows |
| Derived partition delay | p50 and p99 time from an hour closing to its derived partitions being built |
| Batch runs waiting for a slot | Scheduled vs backfill runs in the queue |
| Oldest scheduled run waiting | How long the hourly runs are being held up (SchedulerBacklogged's input) |
| Dead-lettered events by reason | Background `malformed` noise vs a `schema_mismatch` fault, per job |
| Row-count checks passing | How many of the 4 raw tables pass (4 = all) |
| Late events by topic | Events that arrived for an hour already complete |
| Batch reprocessing runs | Partitions being rebuilt because late or replayed data changed their inputs |
| Events produced by topic | Where the traffic comes from |

## Pipeline health and measured numbers

The observability pipeline watching itself:

* **Stored series.** How many time series the store holds.
* **Per-run duration series.** `pipeline_batch_run_duration_seconds` has a run
  id label, so every batch attempt makes a new series. Its budget is 200. A
  normal day uses about 115; on the incident day the backfill and reprocessing
  fill it at 21:35 and the line goes flat.
* **Samples dropped by cardinality cap.** From 21:35, new run series are
  dropped and counted, and the `CardinalityCapTripped` meta-alert fires. The
  demo shows that an unbounded label is caught and costs a known amount,
  instead of growing memory forever.
* **Measured numbers.** Real benchmarks from the CI machine that built this
  page: ingestion samples/s, and query latency p50/p99 for every panel and
  alert query. They change slightly between builds.

![Pipeline health](screenshots/pipeline-health.png)

## A six-stop tour

| Link | What to look for |
|---|---|
| [09:45, hot partition](https://thedtripp.github.io/data-pipeline-observability/#t=35100) | A hot key sends 55% of `page_views` to partition 5. In the topology one `sessionizer` cell is dark with a ▲, and the other seven are fine. **ConsumerLagHigh** fires for `sessionizer`, and because a table's watermark is its slowest partition's, `raw.sessions` goes **Stale** too. |
| [11:10, the cascade](https://thedtripp.github.io/data-pipeline-observability/#t=40200) | The hot key was fixed at 10:00, but the hours it delayed are still late downstream. **FreshnessSLOBreached** fires on the four tables built from `raw.sessions`. `agg.revenue_hourly` doesn't read sessions and stays fresh. |
| [15:10, schema change](https://thedtripp.github.io/data-pipeline-observability/#t=54600) | Switch topology to **Completeness**: every `dim.users` hour since 13:00 has only about 60% of its rows. Its freshness is fine, and the row-count check is what fires. Batch jobs refuse to build on it, give up, and the tables after them go stale. Full write-up: [incident.md](incident.md). |
| [18:15, backfill](https://thedtripp.github.io/data-pipeline-observability/#t=65700) | A 168-run backfill was launched at normal priority at 17:00. Batch slots sit at 100%, *Oldest scheduled run waiting* climbs past 15 min, and **SchedulerBacklogged** fires, then **FreshnessSLOBreached** on all five derived tables. At 18:30 it is moved to low priority and the hourly runs catch up. |
| [20:45, late data](https://thedtripp.github.io/data-pipeline-observability/#t=74700) | A mobile client flushes its offline queue: 8% of `page_views` arrive 1 to 3 hours late. **LateDataArriving** fires and *Batch reprocessing runs* climbs as outdated partitions are rebuilt. No freshness alert fires: reprocessing runs below scheduled priority. |
| [21:45, cardinality cap](https://thedtripp.github.io/data-pipeline-observability/#t=78300) | Bottom of the page: per-run series flat at 200, the drop counter climbing, and **CardinalityCapTripped** firing. |

## Dark mode

The button at top right switches theme. It follows your OS setting by default.
Colour ramps flip in dark mode, so "near zero" always blends into the
background.

![Dark mode during the backfill](screenshots/dark-mode.png)

## Building it yourself

```bash
python run.py build                # simulate, measure, write site/
python -m http.server -d site      # http://localhost:8000
```

`python run.py serve` serves the same page plus a live query API. See
[query-language.md](query-language.md).
