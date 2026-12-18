"""Prometheus-style instrumentation used by adapter models.

Adapters update Counters, Gauges and Histograms as their simulation runs.
At every scrape the registry snapshots all children into flat samples
``(name, labels, value)`` where ``labels`` is a sorted tuple of (key, value)
pairs. Histograms expand into ``_bucket{le=...}``, ``_sum`` and ``_count``
series exactly as the Prometheus exposition format does.
"""

from __future__ import annotations

import math
from typing import Iterable

Labels = tuple  # tuple[tuple[str, str], ...], sorted by key


def make_labels(names: tuple, values: tuple) -> Labels:
    return tuple(sorted(zip(names, (str(v) for v in values))))


class _Metric:
    kind = "untyped"

    def __init__(self, name: str, help: str, labelnames: Iterable[str] = ()):
        self.name = name
        self.help = help
        self.labelnames = tuple(labelnames)
        self._children: dict = {}

    def _key(self, labelvalues: tuple) -> tuple:
        if len(labelvalues) != len(self.labelnames):
            raise ValueError(
                f"{self.name}: expected labels {self.labelnames}, got {labelvalues}"
            )
        return tuple(str(v) for v in labelvalues)


class Counter(_Metric):
    """Monotonic counter. Only ``inc`` with a non-negative amount."""

    kind = "counter"

    def inc(self, *labelvalues, amount: float = 1.0) -> None:
        if amount < 0:
            raise ValueError("counters only go up")
        key = self._key(labelvalues)
        self._children[key] = self._children.get(key, 0.0) + amount

    def get(self, *labelvalues) -> float:
        return self._children.get(self._key(labelvalues), 0.0)

    def samples(self):
        for key, value in self._children.items():
            yield self.name, make_labels(self.labelnames, key), value


class Gauge(_Metric):
    kind = "gauge"

    def set(self, value: float, *labelvalues) -> None:
        self._children[self._key(labelvalues)] = float(value)

    def get(self, *labelvalues) -> float:
        return self._children.get(self._key(labelvalues), 0.0)

    def remove(self, *labelvalues) -> None:
        self._children.pop(self._key(labelvalues), None)

    def samples(self):
        for key, value in self._children.items():
            yield self.name, make_labels(self.labelnames, key), value


class Histogram(_Metric):
    """Cumulative-bucket histogram, Prometheus semantics (``le`` includes +Inf)."""

    kind = "histogram"

    def __init__(self, name, help, labelnames=(), buckets=(0.1, 1, 10)):
        super().__init__(name, help, labelnames)
        self.buckets = tuple(sorted(float(b) for b in buckets)) + (math.inf,)

    def observe(self, value: float, *labelvalues) -> None:
        key = self._key(labelvalues)
        child = self._children.get(key)
        if child is None:
            child = self._children[key] = [[0.0] * len(self.buckets), 0.0, 0.0]
        counts = child[0]
        for i, bound in enumerate(self.buckets):
            if value <= bound:
                counts[i] += 1
                break
        child[1] += value
        child[2] += 1

    def samples(self):
        for key, (counts, total, count) in self._children.items():
            base = make_labels(self.labelnames, key)
            running = 0.0
            for bound, c in zip(self.buckets, counts):
                running += c
                le = "+Inf" if math.isinf(bound) else _fmt_bound(bound)
                yield self.name + "_bucket", tuple(sorted(base + (("le", le),))), running
            yield self.name + "_sum", base, total
            yield self.name + "_count", base, count


def _fmt_bound(b: float) -> str:
    return str(int(b)) if b == int(b) else repr(b)


class Registry:
    def __init__(self):
        self.metrics: dict[str, _Metric] = {}

    def _register(self, metric):
        if metric.name in self.metrics:
            raise ValueError(f"duplicate metric {metric.name}")
        self.metrics[metric.name] = metric
        return metric

    def counter(self, name, help, labelnames=()):
        return self._register(Counter(name, help, labelnames))

    def gauge(self, name, help, labelnames=()):
        return self._register(Gauge(name, help, labelnames))

    def histogram(self, name, help, labelnames=(), buckets=(0.1, 1, 10)):
        return self._register(Histogram(name, help, labelnames, buckets))

    def kind_of(self, series_name: str) -> str:
        """Storage kind for a flat series name: 'counter' or 'gauge'."""
        m = self.metrics.get(series_name)
        if m is None:
            for suffix in ("_bucket", "_sum", "_count"):
                if series_name.endswith(suffix):
                    m = self.metrics.get(series_name[: -len(suffix)])
                    if m is not None and m.kind == "histogram":
                        return "counter"
            return "gauge"
        return "counter" if m.kind == "counter" else "gauge"

    def collect(self):
        for metric in self.metrics.values():
            yield from metric.samples()

    def exposition(self) -> str:
        """Prometheus text exposition format (what a /metrics endpoint serves)."""
        out = []
        for metric in self.metrics.values():
            out.append(f"# HELP {metric.name} {metric.help}")
            out.append(f"# TYPE {metric.name} {metric.kind}")
            for name, labels, value in metric.samples():
                if labels:
                    lbl = ",".join(f'{k}="{v}"' for k, v in labels)
                    out.append(f"{name}{{{lbl}}} {value:g}")
                else:
                    out.append(f"{name} {value:g}")
        return "\n".join(out) + "\n"
