"""Data pipeline adapter: metric budgets, golden signals, alerts, topology."""

from factory_core.adapter import Adapter, Panel, Query
from factory_core.alerts import AlertRule

from sim import pipeline
from sim.scenarios import scenarios as _scenarios

PRODUCED = "sum(rate(pipeline_events_produced_total[5m]))"
CONSUMED = "sum(rate(pipeline_events_consumed_total[5m]))"
DLQ = "sum(rate(pipeline_events_failed_total[5m]))"
DLQ_RATIO = f"{DLQ} / ({DLQ} + {CONSUMED})"
JOB_DLQ_RATIO = ("sum by (job) (rate(pipeline_events_failed_total[5m])) / "
                 "(sum by (job) (rate(pipeline_events_failed_total[5m])) + "
                 "sum by (job) (rate(pipeline_events_consumed_total[5m])))")


class DataPipelineAdapter(Adapter):
    name = "data_pipeline"
    title = "Data Pipeline Observability"
    tagline = ("A simulated event pipeline: partitioned topics read by stream processors, "
               "watched through golden signals and consumer lag.")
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
            Panel("latency", "Consumer lag", "latency", "seconds", [
                Query("Worst partition", "max(pipeline_consumer_lag_seconds)"),
                Query("Average partition", "avg(pipeline_consumer_lag_seconds)"),
            ], description="Age of the oldest unprocessed event: how far behind real time the stream jobs are.",
               references=[{"label": "lag SLO 2 min", "value": pipeline.LAG_SLO_S}]),
            Panel("saturation", "Processor utilization", "saturation", "ratio", [
                Query("{job}", "max by (job) (pipeline_processor_utilization_ratio)"),
            ], description="Processed / capacity per stream job. At 100% a job can't keep up and lag grows.",
               y_max=1.1),
            Panel("errors", "Dead-letter ratio", "errors", "ratio", [
                Query("Dead-lettered / all", DLQ_RATIO),
            ], description="Events that failed processing and went to the dead-letter queue. "
                           "The alert fires per job at 1%.", y_max=0.02),
            Panel("lag_by_job", "Worst lag by stream job", "breakdown", "seconds", [
                Query("{job}", "max by (job) (pipeline_consumer_lag_seconds)"),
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
                           "tag": None, "category": None}
                          for p, lag in zip(job.partitions, lags)],
            })
        return {"layout": "grid", "groups": groups}

    def topology_meta(self):
        return {
            "title": "Pipeline", "group_noun": "job", "cell_noun": "partition",
            "modes": [
                {"id": "lag", "label": "Lag vs SLO", "kind": "sequential", "value": "lag", "ramp": "orange",
                 "min": 0, "max": 2, "format": "percent", "mark": 1, "mark_label": "over SLO"},
            ],
            "statuses": {
                "ok": {"label": "Healthy", "level": "good"},
                "lagging": {"label": "Lagging", "level": "warning"},
            },
        }

    def headline_stats(self, run):
        m = run.model
        produced = sum(m.m_produced._children.values())
        return [
            {"label": "Events produced", "value": int(produced), "unit": "count",
             "note": f"{len(pipeline.TOPICS)} topics x {pipeline.PARTITIONS} partitions"},
            {"label": "Stream jobs", "value": len(m.jobs), "unit": "count"},
        ]


ADAPTER = DataPipelineAdapter()
