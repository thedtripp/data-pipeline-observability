"""Data pipeline adapter: metric budgets, golden signals, alerts, topology."""

from factory_core.adapter import Adapter, Panel, Query
from factory_core.alerts import AlertRule

from sim import pipeline
from sim.scenarios import scenarios as _scenarios

PRODUCED = "sum(rate(pipeline_events_produced_total[5m]))"
CONSUMED = "sum(rate(pipeline_events_consumed_total[5m]))"
DLQ = "sum(rate(pipeline_events_failed_total[5m]))"
DLQ_RATIO = f"{DLQ} / ({DLQ} + {CONSUMED})"
FRESH_RATIO = "pipeline_table_freshness_seconds / pipeline_table_freshness_slo_seconds"
JOB_DLQ_RATIO = ("sum by (job) (rate(pipeline_events_failed_total[5m])) / "
                 "(sum by (job) (rate(pipeline_events_failed_total[5m])) + "
                 "sum by (job) (rate(pipeline_events_consumed_total[5m])))")


class DataPipelineAdapter(Adapter):
    name = "data_pipeline"
    title = "Data Pipeline Observability"
    tagline = ("A simulated data pipeline: partitioned event topics, stream processors and the "
               "warehouse tables they feed, watched through golden signals and freshness SLOs.")
    default_scenario = "hot_partition"
    topology_interval_s = 300
    cardinality_caps = {"pipeline_consumer_lag_seconds": 256}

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
            Panel("saturation", "Processor utilization", "saturation", "ratio", [
                Query("{job}", "max by (job) (pipeline_processor_utilization_ratio)"),
            ], description="Processed / capacity per stream job. At 100% a job can't keep up and lag grows.",
               y_max=1.1),
            Panel("errors", "Dead-letter ratio", "errors", "ratio", [
                Query("Dead-lettered / all", DLQ_RATIO),
            ], description="Events that failed processing and went to the dead-letter queue. "
                           "The alert fires per job at 1%.", y_max=0.02),
            Panel("lag_by_job", "Worst consumer lag by stream job", "breakdown", "seconds", [
                Query("{job}", "max by (job) (pipeline_consumer_lag_seconds)"),
            ], references=[{"label": "lag alert", "value": pipeline.LAG_SLO_S}]),
            Panel("freshness", "Table freshness", "breakdown", "seconds", [
                Query("{table}", "max by (table) (pipeline_table_freshness_seconds)"),
            ]),
            Panel("completeness", "Last hour's partition completeness", "breakdown", "ratio", [
                Query("{table}", "min by (table) (pipeline_table_partition_completeness_ratio)"),
            ], y_max=1),
            Panel("rows", "Rows written by table", "breakdown", "per_second", [
                Query("{table}", "sum by (table) (rate(pipeline_rows_written_total[5m]))"),
            ]),
            Panel("backlog", "Events waiting by job", "breakdown", "count", [
                Query("{job}", "sum by (job) (pipeline_consumer_lag_events)"),
            ]),
            Panel("produced", "Events produced by topic", "breakdown", "per_second", [
                Query("{topic}", "sum by (topic) (rate(pipeline_events_produced_total[5m]))"),
            ]),
            Panel("ingest_series", "Stored series", "ingestion", "count", [
                Query("Series", "factory_tsdb_series"),
            ]),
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
            if h == now_h:
                behind = table.freshness_s(now) / table.slo_s
            elif done is not None and done < 0.999:
                behind = (now - (h + 1) * pipeline.H) / table.slo_s
            else:
                behind = 0.0
            values = {"lag": round(behind, 3)}
            if done is not None:
                values["complete"] = round(done, 4)
            cells.append({"id": f"{table.name}/{h}", "values": values,
                          "tag": f"{table.name} {label}", "category": None})
        stale = table.freshness_s(now) > table.slo_s
        return {"id": table.name, "label": table.name, "section": f"{table.kind} tables",
                "status": "stale" if stale else "ok", "cells": cells}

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
        ]


ADAPTER = DataPipelineAdapter()
