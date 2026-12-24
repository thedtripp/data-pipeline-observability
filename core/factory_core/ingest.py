"""Scrape ingestion with per-metric label-cardinality caps.

High-cardinality labels (a job id, a pod uid) are how metrics systems fall
over. Each metric name gets a budget of distinct label combinations (default
10,000 per the spec; adapters can set tighter budgets per metric). Samples
for a *new* combination past the budget are dropped and counted, never stored;
existing series keep flowing.

For metrics with an explicit budget, a combination that receives no samples
for ``SERIES_STALE_S`` (an hour) leaves the budget, the way Prometheus retires
series that stop being scraped. So once a bad label is fixed and the exporter
stops sending the junk series, the budget frees up again. Its stored history
stays queryable.

The ingestor reports on itself through ordinary series written into the same
TSDB, so the dashboard can chart ingestion health like anything else:

    factory_ingest_samples_total
    factory_ingest_dropped_samples_total{metric="..."}
    factory_tsdb_series
"""

from __future__ import annotations

DEFAULT_CARDINALITY_CAP = 10_000
SERIES_STALE_S = 3600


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
        # last sample time per budget key, kept only for metrics with an explicit cap
        self._last: dict[str, dict] = {}
        # earliest time a capped metric's budget could free a place; until then
        # a full budget is just full and needs no scan
        self._next_expiry: dict[str, int] = {}
        self._metric_of: dict[str, str] = {}
        self._kinds: dict[str, str] = {}
        self.ingested = 0
        self.dropped: dict[str, int] = {}

    def cap_for(self, metric: str) -> int:
        return self.caps.get(metric, self.default_cap)

    def ingest(self, t: int, samples) -> None:
        tsdb = self.tsdb
        caps = self.caps
        for name, labels, value in samples:
            metric = self._metric_of.get(name)
            if metric is None:
                metric = self._metric_of[name] = base_metric(name)
            capped = metric in caps
            # capped metrics check the budget on every sample, so a series that
            # expired from it and comes back has to win a place again
            if capped or not tsdb.has_series(name, labels):
                budget_key = tuple(kv for kv in labels if kv[0] != "le")
                seen = self._seen.setdefault(metric, set())
                if budget_key not in seen:
                    if capped and len(seen) >= self.cap_for(metric) \
                            and t >= self._next_expiry.get(metric, t):
                        self._expire(metric, t)
                    if len(seen) >= self.cap_for(metric):
                        self.dropped[metric] = self.dropped.get(metric, 0) + 1
                        continue
                    seen.add(budget_key)
                if capped:
                    self._last.setdefault(metric, {})[budget_key] = t
            kind = self._kinds.get(name)
            if kind is None:
                kind = self._kinds[name] = self.kind_of(name)
            tsdb.append(name, labels, kind, t, value)
            self.ingested += 1
        self._self_metrics(t)

    def _expire(self, metric: str, t: int) -> None:
        """Free budget held by combinations with no samples for SERIES_STALE_S.

        One scan, then nothing can expire before the oldest remaining
        combination goes stale (last-sample times only move forward), so the
        next scan waits for that. A flood of new combinations against a full
        budget costs one scan per staleness horizon, not one per sample."""
        last = self._last.get(metric, {})
        seen = self._seen[metric]
        for key in [k for k in seen if last.get(k, t) <= t - SERIES_STALE_S]:
            seen.discard(key)
            last.pop(key, None)
        oldest = min((last.get(k, t) for k in seen), default=t)
        self._next_expiry[metric] = max(oldest + SERIES_STALE_S, t + 1)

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
