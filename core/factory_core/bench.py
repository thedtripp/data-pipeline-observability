"""Measurements quoted in each adapter's README.

* Ingestion: replay pre-collected scrapes into a fresh TSDB through the
  ingestor, timing only ingest + storage (simulation cost excluded).
* Query latency: every golden-signal and breakdown query, as a range query
  over the full run at 60 s step (dashboard resolution) and over the last
  hour at 10 s step (raw tier), repeated; p50/p99 per class.
"""

from __future__ import annotations

import statistics
import time

from .ingest import Ingestor
from .promql import query_range
from .tsdb import TSDB


def _pct(values, q):
    s = sorted(values)
    if not s:
        return None
    k = (len(s) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def bench_ingest(run, scrapes=None):
    """Re-collect the model's final registry state ``scrapes`` times at
    successive timestamps. The label sets match a real scrape, so storage cost
    is representative even though values repeat."""
    model = run.model
    samples = list(model.registry.collect())
    n = scrapes or run.scrapes
    tsdb = TSDB()
    ingestor = Ingestor(tsdb, model.registry.kind_of, caps=run.adapter.cardinality_caps)
    began = time.perf_counter()
    for i in range(n):
        ingestor.ingest(i * run.scrape_interval, samples)
    elapsed = time.perf_counter() - began
    total = ingestor.ingested
    return {
        "scrapes": n,
        "samples_per_scrape": len(samples),
        "samples": total,
        "seconds": round(elapsed, 3),
        "samples_per_second": round(total / elapsed),
    }


def bench_queries(run, repeats=5):
    tsdb = run.tsdb
    exprs = [q.expr for p in run.adapter.panels() for q in p.queries]
    exprs += [r.expr for r in run.adapter.alert_rules()]
    end = run.end
    classes = {
        "full_range_60s_step": (0, end, 60),
        "last_hour_10s_step": (max(0, end - 3600), end, 10),
    }
    out = {}
    for name, (start, stop, step) in classes.items():
        times = []
        for _ in range(repeats):
            for expr in exprs:
                t0 = time.perf_counter()
                query_range(tsdb, expr, start, stop, step)
                times.append((time.perf_counter() - t0) * 1000)
        out[name] = {
            "queries": len(times),
            "p50_ms": round(_pct(times, 0.5), 2),
            "p99_ms": round(_pct(times, 0.99), 2),
            "max_ms": round(max(times), 2),
            "mean_ms": round(statistics.fmean(times), 2),
        }
    return out


def run_all(run):
    return {"ingest_bench": bench_ingest(run), "query_bench": bench_queries(run)}
