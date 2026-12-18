"""Data pipeline adapter: metric budgets, golden signals, alerts, topology."""

from factory_core.adapter import Adapter, Panel, Query
from factory_core.alerts import AlertRule

from sim import batch, pipeline
from sim.scenarios import scenarios as _scenarios

PRODUCED = "sum(rate(pipeline_events_produced_total[5m]))"
CONSUMED = "sum(rate(pipeline_events_consumed_total[5m]))"
DLQ = "sum(rate(pipeline_events_failed_total[5m]))"
DLQ_RATIO = f"{DLQ} / ({DLQ} + {CONSUMED})"
FRESH_RATIO = "pipeline_table_freshness_seconds / pipeline_table_freshness_slo_seconds"
ATTEMPTS = 'sum(increase(pipeline_batch_runs_total{kind="scheduled"}[1h]))'
BAD_ATTEMPTS = 'sum(increase(pipeline_batch_runs_total{kind="scheduled",outcome!="success"}[1h]))'
DELAY_P = "histogram_quantile({q}, sum by (le) (rate(pipeline_partition_delay_seconds_bucket[2h])))"
JOB_DLQ_RATIO = ("sum by (job) (rate(pipeline_events_failed_total[5m])) / "
                 "(sum by (job) (rate(pipeline_events_failed_total[5m])) + "
                 "sum by (job) (rate(pipeline_events_consumed_total[5m])))")


class DataPipelineAdapter(Adapter):
    name = "data_pipeline"
    title = "Data Pipeline Observability"
    tagline = ("A simulated data pipeline: partitioned event topics, stream processors, warehouse tables "
               "and hourly batch jobs, watched through golden signals and freshness SLOs.")
    default_scenario = "incident"
    topology_interval_s = 300
    # Label-cardinality budgets (distinct label sets per metric). The per-run
    # metric is the deliberate mistake: a run id as a label, capped at 200.
    cardinality_caps = {"pipeline_consumer_lag_seconds": 256, "pipeline_batch_run_duration_seconds": 200}

    def scenarios(self):
        return _scenarios()

    def build_model(self, scenario, seed):
        return pipeline.Pipeline(scenario, seed)

    def panels(self):
        return [
            Panel("throughput", "Event throughput", "throughput", "per_second", [
                Query("Produced", PRODUCED),
                Query("Processed", CONSUMED),
            ], description="Events published to all topics vs events the stream jobs processed. "
                           "Produced above processed means a backlog is building."),
            Panel("latency", "Data freshness vs SLO", "latency", "ratio", [
                Query("Worst table", f"max({FRESH_RATIO})"),
                Query("Average table", f"avg({FRESH_RATIO})"),
            ], description="How old each table's newest complete data is, as a share of its freshness target. "
                           "Above 100% the people and jobs reading the table see stale data.",
               references=[{"label": "SLO", "value": 1}]),
            Panel("saturation", "Processor and scheduler utilization", "saturation", "ratio", [
                Query("{job}", "max by (job) (pipeline_processor_utilization_ratio)"),
                Query("Batch scheduler slots", "sum(pipeline_scheduler_slots_busy) / sum(pipeline_scheduler_slots_total)"),
            ], description="Processed / capacity per stream job, and the share of batch worker slots in use. "
                           "At 100% work queues up.", y_max=1.1),
            Panel("errors", "Error ratios", "errors", "ratio", [
                Query("Dead-lettered events", DLQ_RATIO),
                Query("Failed batch attempts (1 h)", f"{BAD_ATTEMPTS} / {ATTEMPTS}"),
            ], description="Stream events sent to the dead-letter queue, and batch run attempts that failed "
                           "(retried or given up).", y_max=0.05),
            Panel("lag_by_job", "Worst consumer lag by stream job", "breakdown", "seconds", [
                Query("{job}", "max by (job) (pipeline_consumer_lag_seconds)"),
            ], references=[{"label": "lag alert", "value": pipeline.LAG_SLO_S}]),
            Panel("freshness", "Table freshness", "breakdown", "seconds", [
                Query("{table}", "max by (table) (pipeline_table_freshness_seconds)"),
            ]),
            Panel("completeness", "Last hour's partition completeness", "breakdown", "ratio", [
                Query("{table}", "min by (table) (pipeline_table_partition_completeness_ratio)"),
            ], y_max=1),
            Panel("delay", "Derived partition delay", "breakdown", "seconds", [
                Query("p50", DELAY_P.format(q=0.5)),
                Query("p99", DELAY_P.format(q=0.99)),
            ], description="Time from an hour closing to its derived partitions being built, over 2 h."),
            Panel("scheduler", "Batch runs waiting for a slot", "breakdown", "count", [
                Query("{kind}", "sum by (kind) (pipeline_scheduler_queued_runs)"),
            ]),
            Panel("oldest", "Oldest scheduled run waiting", "breakdown", "seconds", [
                Query("Scheduled", 'max(pipeline_scheduler_oldest_queued_seconds{kind="scheduled"})'),
            ], references=[{"label": "alert", "value": 900}]),
            Panel("dlq", "Dead-lettered events by reason", "breakdown", "per_second", [
                Query("{job} {reason}", "sum by (job, reason) (rate(pipeline_events_failed_total[5m]))"),
            ]),
            Panel("quality", "Row-count checks passing", "breakdown", "count", [
                Query("Raw tables passing", 'sum(pipeline_quality_check_passing{check="row_count"})'),
            ], description="Raw tables whose newest fully processed hour has at least 99% of the rows "
                           "its producers reported sending (4 = all pass)."),
            Panel("late", "Late events by topic", "breakdown", "per_second", [
                Query("{topic}", "sum by (topic) (rate(pipeline_late_events_total[15m]))"),
            ], description="Events whose hour was already complete when they arrived."),
            Panel("reprocess", "Batch reprocessing runs", "breakdown", "per_hour", [
                Query("Reprocess runs", 'sum(rate(pipeline_batch_runs_total{kind="reprocess"}[1h])) * 3600'),
            ], description="Partitions rebuilt because late or replayed data changed their inputs."),
            Panel("produced", "Events produced by topic", "breakdown", "per_second", [
                Query("{topic}", "sum by (topic) (rate(pipeline_events_produced_total[5m]))"),
            ]),
            Panel("ingest_series", "Stored series", "ingestion", "count", [
                Query("Series", "factory_tsdb_series"),
            ]),
            Panel("run_series", "Per-run duration series", "ingestion", "count", [
                Query("Stored", "count(pipeline_batch_run_duration_seconds)"),
            ], description="pipeline_batch_run_duration_seconds has a run id label: one new series per "
                           "batch run attempt. Its budget is 200; past it, new runs are dropped.",
               references=[{"label": "cap", "value": 200}]),
            Panel("ingest_drops", "Samples dropped by cardinality cap", "ingestion", "per_min", [
                Query("{metric}", "sum by (metric) (rate(factory_ingest_dropped_samples_total[5m])) * 60"),
            ]),
        ]

    def alert_rules(self):
        return [
            AlertRule("ConsumerLagHigh", "max by (job) (pipeline_consumer_lag_seconds)", ">", pipeline.LAG_SLO_S,
                      5 * 60, "warning", "A stream job is more than 2 min behind for 5 m", "latency", "seconds"),
            AlertRule("FreshnessSLOBreached", f"max by (table) ({FRESH_RATIO})", ">", 1, 5 * 60, "critical",
                      "A table's data is older than its freshness target for 5 m", "latency", "ratio"),
            AlertRule("SchedulerBacklogged", 'max(pipeline_scheduler_oldest_queued_seconds{kind="scheduled"})',
                      ">", 900, 10 * 60, "warning",
                      "Hourly batch runs have waited over 15 min for a worker slot for 10 m",
                      "saturation", "seconds"),
            AlertRule("BatchRunFailed",
                      'sum by (job) (increase(pipeline_batch_runs_total{kind="scheduled",outcome="failed"}[1h]))',
                      ">", 0, 0, "critical", "A batch job gave up on a partition after all retries",
                      "errors", "count"),
            AlertRule("QualityCheckFailing", 'min by (table) (pipeline_quality_check_passing{check="row_count"})',
                      "<", 1, 5 * 60, "warning",
                      "A raw table's newest complete hour is missing over 1% of its rows for 5 m",
                      "errors", "count"),
            AlertRule("LateDataArriving", "sum by (topic) (rate(pipeline_late_events_total[15m]))", ">", 1,
                      10 * 60, "warning", "Events are arriving for hours already marked complete",
                      "late", "per_second"),
            AlertRule("DeadLetterRateHigh", JOB_DLQ_RATIO, ">", 0.01, 5 * 60, "critical",
                      "More than 1% of a stream job's events failing for 5 m", "errors", "ratio"),
            AlertRule("CardinalityCapTripped",
                      "sum by (metric) (rate(factory_ingest_dropped_samples_total[5m]))", ">", 0, 0,
                      "warning", "A metric exceeded its label-cardinality budget; new series dropped",
                      "ingestion", "per_second"),
        ]

    def topology(self, m):
        groups = []
        for job in m.jobs.values():
            lags = [p.lag_s(m.t) for p in job.partitions]
            status = "lagging" if max(lags) > pipeline.LAG_SLO_S else "ok"
            groups.append({
                "id": job.name, "label": job.name, "section": "stream jobs", "status": status,
                "cells": [{"id": f"{job.name}/p{p.index}",
                           "values": {"lag": round(lag / pipeline.LAG_SLO_S, 3)},
                           "tag": f"{job.topic} partition {p.index}", "category": None}
                          for p, lag in zip(job.partitions, lags)],
            })
        groups += [self._table_group(m, t) for t in m.tables.values()]
        return {"layout": "grid", "groups": groups}

    HOURS_SHOWN = 8

    def _table_group(self, m, table):
        """One cell per hourly partition, oldest first, ending with the open hour."""
        now, now_h = m.t, m.t // pipeline.H
        cells = []
        for h in range(now_h - self.HOURS_SHOWN + 1, now_h + 1):
            label = f"{h % 24:02d}:00-{(h + 1) % 24:02d}:00"
            if h < 0:
                cells.append({"id": f"{table.name}/{h}", "values": {}, "tag": None, "category": None})
                continue
            done = table.completeness(h)
            if h == now_h and table.kind == "derived":
                cells.append({"id": f"{table.name}/{h}", "values": {}, "tag": label, "category": None})
                continue
            if h == now_h:
                behind = table.freshness_s(now) / table.slo_s
            elif done is not None and done < 0.999:
                behind = (now - (h + 1) * pipeline.H) / table.slo_s
            else:
                behind = 0.0
            values = {"lag": round(behind, 3)}
            if done is not None:
                values["complete"] = round(done, 4)
            cells.append({"id": f"{table.name}/{h}", "values": values, "tag": label, "category": None})
        stale = table.freshness_s(now) > table.slo_s
        failing = bool(m.gave_up.get(table.name))
        bad_rows = table.kind == "raw" and not m.m_quality.get(table.name, "row_count")
        return {"id": table.name, "label": table.name, "section": f"{table.kind} tables",
                "status": "failing" if failing else "quality" if bad_rows else "stale" if stale else "ok",
                "cells": cells}

    def topology_meta(self):
        return {
            "title": "Pipeline", "group_noun": "job or table", "cell_noun": "partition",
            "tag_noun": "partition",
            "modes": [
                {"id": "lag", "label": "Behind vs SLO", "kind": "sequential", "value": "lag", "ramp": "orange",
                 "min": 0, "max": 2, "format": "percent", "mark": 1, "mark_label": "over SLO"},
                {"id": "complete", "label": "Completeness", "kind": "sequential", "value": "complete",
                 "ramp": "blue", "min": 0, "max": 1, "format": "percent"},
            ],
            "statuses": {
                "ok": {"label": "Healthy", "level": "good"},
                "lagging": {"label": "Lagging", "level": "warning"},
                "stale": {"label": "Stale", "level": "serious"},
                "quality": {"label": "Rows missing", "level": "serious"},
                "failing": {"label": "Failing", "level": "critical"},
            },
        }

    def headline_stats(self, run):
        m = run.model
        produced = sum(m.m_produced._children.values())
        return [
            {"label": "Events produced", "value": int(produced), "unit": "count",
             "note": f"{len(pipeline.TOPICS)} topics x {pipeline.PARTITIONS} partitions"},
            {"label": "Rows written", "value": int(sum(m.m_rows._children.values())), "unit": "count",
             "note": f"{len(m.tables)} warehouse tables"},
            {"label": "Batch runs", "value": int(sum(v for k, v in m.m_runs._children.items() if "success" in k)),
             "unit": "count", "note": f"{len(batch.BATCH_JOBS)} hourly jobs on {batch.SLOTS} worker slots"},
        ]


ADAPTER = DataPipelineAdapter()
