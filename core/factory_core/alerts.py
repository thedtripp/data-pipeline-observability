"""Threshold alert rules with a ``for`` duration, evaluated over a range.

A rule is pending while its condition holds and fires once it has held for
``for_s`` seconds, the same state machine Prometheus alerting rules use.
Evaluating over a whole simulated run yields firing *intervals*, which the
dashboard draws as bands on every chart and shows in the alert banner.
"""

from __future__ import annotations

import operator
from dataclasses import dataclass, field

from .promql import query_range

OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}


@dataclass
class AlertRule:
    name: str
    expr: str
    op: str
    threshold: float
    for_s: int
    severity: str  # "warning" | "critical"
    summary: str
    panel: str = ""  # panel id (or golden signal name) this alert is drawn on
    unit: str = ""  # display unit of the expression's value (same codes as Panel.unit)
    labels: dict = field(default_factory=dict)


def evaluate(rule: AlertRule, tsdb, start: int, end: int, step: int = 60):
    """Return firing intervals: [{start, end, labels, peak}]."""
    res = query_range(tsdb, rule.expr, start, end, step)
    cmp = OPS[rule.op]
    ts = res["timestamps"]
    intervals = []
    for series in res["series"]:
        pending_since = None
        firing = None
        for t, v in zip(ts, series["values"]):
            hit = v is not None and cmp(v, rule.threshold)
            if hit:
                if pending_since is None:
                    pending_since = t
                if firing is None and t - pending_since >= rule.for_s:
                    firing = {"start": t, "end": t, "labels": series["labels"], "peak": v}
                if firing is not None:
                    firing["end"] = t
                    if cmp(v, firing["peak"]):
                        firing["peak"] = v
            else:
                pending_since = None
                if firing is not None:
                    intervals.append(firing)
                    firing = None
        if firing is not None:
            intervals.append(firing)
    return intervals


def evaluate_all(rules, tsdb, start, end, step=60):
    out = []
    for rule in rules:
        for iv in evaluate(rule, tsdb, start, end, step):
            out.append(
                {
                    "alert": rule.name,
                    "severity": rule.severity,
                    "summary": rule.summary,
                    "panel": rule.panel,
                    "unit": rule.unit,
                    "threshold": rule.threshold,
                    "op": rule.op,
                    **iv,
                }
            )
    out.sort(key=lambda a: (a["start"], a["alert"]))
    return out
