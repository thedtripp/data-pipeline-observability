"""Scrape ingestion with per-metric label-cardinality caps.

High-cardinality labels (a job id, a pod uid) are how metrics systems fall
over. Each metric name gets a budget of distinct label combinations (default
10,000 per the spec; adapters can set tighter budgets per metric). Samples
for a *new* combination past the budget are dropped and counted, never stored;
existing series keep flowing.

The ingestor reports on itself through ordinary series written into the same
TSDB, so the dashboard can chart ingestion health like anything else:

    factory_ingest_samples_total
    factory_ingest_dropped_samples_total{metric="..."}
    factory_tsdb_series
"""

from __future__ import annotations

DEFAULT_CARDINALITY_CAP = 10_000


def base_metric(series_name: str) -> str:
    for suffix in ("_bucket", "_sum", "_count"):
        if series_name.endswith(suffix):
            return series_name[: -len(suffix)]
    return series_name


class Ingestor:
    def __init__(self, tsdb, kind_of, default_cap=DEFAULT_CARDINALITY_CAP, caps=None):
        self.tsdb = tsdb
        self.kind_of = kind_of
        self.default_cap = default_cap
        self.caps = dict(caps or {})
        # Histogram series (_bucket/_sum/_count) share their base metric's budget,
        # counted in label sets of the base metric (``le`` excluded).
        self._seen: dict[str, set] = {}
        self._kinds: dict[str, str] = {}
        self.ingested = 0
        self.dropped: dict[str, int] = {}

    def cap_for(self, metric: str) -> int:
        return self.caps.get(metric, self.default_cap)

    def ingest(self, t: int, samples) -> None:
        tsdb = self.tsdb
        for name, labels, value in samples:
            if not tsdb.has_series(name, labels):
                metric = base_metric(name)
                budget_key = tuple(kv for kv in labels if kv[0] != "le")
                seen = self._seen.setdefault(metric, set())
                if budget_key not in seen:
                    if len(seen) >= self.cap_for(metric):
                        self.dropped[metric] = self.dropped.get(metric, 0) + 1
                        continue
                    seen.add(budget_key)
            kind = self._kinds.get(name)
            if kind is None:
                kind = self._kinds[name] = self.kind_of(name)
            tsdb.append(name, labels, kind, t, value)
            self.ingested += 1
        self._self_metrics(t)

    def _self_metrics(self, t: int) -> None:
        tsdb = self.tsdb
        tsdb.append("factory_ingest_samples_total", (), "counter", t, float(self.ingested))
        for metric, n in self.dropped.items():
            tsdb.append(
                "factory_ingest_dropped_samples_total",
                (("metric", metric),),
                "counter",
                t,
                float(n),
            )
        tsdb.append("factory_tsdb_series", (), "gauge", t, float(len(tsdb.series)))
