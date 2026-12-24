"""The adapter interface: the only domain-specific code in a factory project.

An adapter supplies:
  * an entity model + simulator (``build_model``) that updates metrics,
  * metric definitions and per-metric cardinality budgets,
  * load profiles and fault scenarios (normal, surge, failure, recovery...),
  * the four golden-signal panels, as PromQL-subset queries,
  * alert rules,
  * a topology view: groups of cells plus layout hints for the visualizer,
  * optionally, sampled traces: one unit of work broken into timed spans.

Everything else (storage, ingestion, query, alerting, dashboard, export) is
core and identical across adapters.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Fault:
    kind: str
    start: int  # seconds from scenario start
    end: int
    params: dict = field(default_factory=dict)

    def active(self, t: int) -> bool:
        return self.start <= t < self.end


@dataclass
class Scenario:
    name: str
    description: str
    duration_s: int
    # Load profile: (time_s, multiplier) breakpoints, linearly interpolated.
    load: list = field(default_factory=lambda: [(0, 1.0)])
    faults: list = field(default_factory=list)

    def load_at(self, t: float) -> float:
        pts = self.load
        if t <= pts[0][0]:
            return pts[0][1]
        for (t0, m0), (t1, m1) in zip(pts, pts[1:]):
            if t0 <= t <= t1:
                return m0 + (m1 - m0) * (t - t0) / (t1 - t0) if t1 > t0 else m1
        return pts[-1][1]

    def faults_of(self, kind: str, t: int):
        return [f for f in self.faults if f.kind == kind and f.active(t)]


@dataclass
class Query:
    label: str
    expr: str


@dataclass
class Panel:
    id: str
    title: str
    signal: str  # throughput | latency | saturation | errors | breakdown
    unit: str  # "per_min", "seconds", "ratio", "percent", "count", "celsius"
    queries: list
    description: str = ""
    y_max: float | None = None
    # Horizontal reference lines: [{"label": ..., "value": ...}]
    references: list = field(default_factory=list)


class Adapter:
    """Subclass and fill in. template/adapter is a complete, runnable example."""

    name = "base"
    title = "Untitled adapter"
    tagline = ""
    domain_primer = ""
    cardinality_caps: dict = {}
    default_scenario = "normal"
    topology_interval_s = 300

    def scenarios(self) -> dict:
        raise NotImplementedError

    def build_model(self, scenario: Scenario, seed: int):
        """Return a model with ``.registry`` and ``.step(t, dt)``. Optional:
        ``.events`` (list of {t, kind, text}) for the incident timeline."""
        raise NotImplementedError

    def panels(self) -> list:
        raise NotImplementedError

    def alert_rules(self) -> list:
        return []

    def topology(self, model) -> dict:
        """Snapshot for the visualizer. Core renders layout "grid":
        {"layout": "grid", "groups": [{"id", "label", "status",
          "cells": [{"id", "values": {...}, "tag": str|None}]}]}"""
        return {"layout": "grid", "groups": []}

    def topology_meta(self) -> dict:
        """Static description of topology modes: which cell value to color by,
        color scale, legend text:
        {"title", "cell_noun", "group_noun", "tag_noun", "category_noun",
         "modes": [{"id", "label", "kind": "sequential", "value", "min", "max",
                    "format", "ramp": "blue"|"orange", "mark", "mark_label"}
                   | {"id", "label", "kind": "categorical", "categories": [...]}],
         "statuses": {status: {"label", "level": "good"|"warning"|"serious"|"critical"}}}"""
        return {}

    def traces(self, model) -> list:
        """Optional. Sampled traces kept by the model, read once after the run:
        [{"id": str, "t": start (s from scenario start), "name": str, "status": str,
          "attrs": {str: str|number},
          "spans": [{"id": str, "parent": span id | None, "name": str, "kind": str,
                     "start": s after the trace start, "duration": s, "status": str,
                     "attrs": {...}}]}]
        Traces may come in any order; export sorts them by t. It keeps every
        trace whose status level is not "good" (see trace_meta) if they fit in
        its budget of 400, otherwise an evenly spaced sample of them, and fills
        any room left with evenly spaced good ones. A trace keeps at most 80
        spans: roots, non-ok spans and their ancestors first, then the
        earliest others; the dashboard says when spans were left out."""
        return []

    def trace_meta(self) -> dict:
        """Static description of traces:
        {"title", "noun", "description", "window_s": how far back the list looks,
         "kinds": [{"id", "label"}]  (span kinds, in legend and colour order),
         "statuses": {status: {"label", "level": "good"|"warning"|"serious"|"critical"}}}"""
        return {}

    def headline_stats(self, run) -> list:
        """Optional stat tiles: [{"label", "value", "unit"}]."""
        return []
