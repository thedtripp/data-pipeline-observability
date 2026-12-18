"""Unit tests for factory_core: storage tiers, ingestion caps, query engine, alerts."""

import math
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "core"))

from factory_core.alerts import AlertRule, evaluate  # noqa: E402
from factory_core.ingest import Ingestor  # noqa: E402
from factory_core.metrics import Registry  # noqa: E402
from factory_core.promql import QueryError, parse, query_range  # noqa: E402
from factory_core.tsdb import TSDB, RingBuffer, TierSpec  # noqa: E402


def values(res, labels=None):
    for s in res["series"]:
        if labels is None or s["labels"] == labels:
            return s["values"]
    raise AssertionError(f"no series {labels} in {[s['labels'] for s in res['series']]}")


class RingBufferTest(unittest.TestCase):
    def test_grows_then_wraps_keeping_newest(self):
        rb = RingBuffer(4)
        for t in range(10):
            rb.append(t, float(t))
        self.assertEqual(len(rb), 4)
        self.assertEqual(rb.oldest(), 6)
        self.assertEqual(rb.range(0, 100), ([6, 7, 8, 9], [6.0, 7.0, 8.0, 9.0]))
        self.assertEqual(rb.range(7, 8), ([7, 8], [7.0, 8.0]))

    def test_range_before_full(self):
        rb = RingBuffer(10)
        for t in (0, 10, 20):
            rb.append(t, 1.0)
        self.assertEqual(rb.range(5, 20)[0], [10, 20])


class TsdbTest(unittest.TestCase):
    def setUp(self):
        self.db = TSDB()
        for t in range(0, 3600 * 3 + 1, 10):
            self.db.append("g", (("k", "a"),), "gauge", t, float(t % 60))  # 0..50 sawtooth
            self.db.append("c", (), "counter", t, float(t))

    def test_gauge_rollup_is_bucket_mean(self):
        s = self.db.select("g")[0]
        ts, vs = s.tier_range(1, 0, 3600)
        self.assertEqual(vs[0], 25.0)  # mean of 0,10,...,50
        self.assertEqual(ts[0], 50)  # stamped at last sample in bucket

    def test_counter_rollup_is_last_value(self):
        s = self.db.select("c")[0]
        ts, vs = s.tier_range(1, 0, 600)
        self.assertEqual(list(zip(ts, vs))[:2], [(50, 50.0), (110, 110.0)])

    def test_hour_tier_and_open_bucket_visible(self):
        s = self.db.select("c")[0]
        ts, vs = s.tier_range(2, 0, 10**9)
        self.assertEqual(ts, [3590, 7190, 10790, 10800])  # 3 closed buckets + open one

    def test_tier_choice(self):
        self.assertEqual(self.db.choose_tier(0, 10), 0)
        self.assertEqual(self.db.choose_tier(0, 60), 1)
        self.assertEqual(self.db.choose_tier(0, 3600), 2)

    def test_tier_falls_back_when_raw_retention_exceeded(self):
        db = TSDB(tiers=(TierSpec("raw", 10, 600), TierSpec("1m", 60, 86400)))
        for t in range(0, 7200, 10):
            db.append("x", (), "gauge", t, 1.0)
        self.assertEqual(db.choose_tier(0, 10), 1)  # raw only holds the last 10 min
        self.assertEqual(db.choose_tier(7200 - 300, 10), 0)


class IngestTest(unittest.TestCase):
    def test_cardinality_cap_drops_new_label_sets_only(self):
        db = TSDB()
        ing = Ingestor(db, lambda n: "gauge", default_cap=3)
        for t in (0, 10):
            ing.ingest(t, [("m", (("id", str(i)),), 1.0) for i in range(5)])
        self.assertEqual(len(db.select("m")), 3)
        self.assertEqual(ing.dropped, {"m": 4})  # 2 extra label sets x 2 scrapes
        drop = db.select("factory_ingest_dropped_samples_total")[0]
        self.assertEqual(drop.raw.range(0, 10)[1], [2.0, 4.0])

    def test_histogram_buckets_share_one_budget(self):
        reg = Registry()
        h = reg.histogram("lat", "x", ("route",), buckets=(1, 2))
        for r in ("a", "b"):
            h.observe(0.5, r)
        db = TSDB()
        ing = Ingestor(db, reg.kind_of, default_cap=1)
        ing.ingest(0, reg.collect())
        routes = {dict(s.labels).get("route") for n in db.by_name for s in db.by_name[n] if n.startswith("lat")}
        self.assertEqual(routes, {"a"})  # all of route=a's buckets kept, route=b dropped


class MetricsTest(unittest.TestCase):
    def test_histogram_is_cumulative_and_exposition_parses(self):
        reg = Registry()
        h = reg.histogram("wait_seconds", "help", ("kind",), buckets=(1, 5))
        for v in (0.5, 3, 3, 100):
            h.observe(v, "x")
        samples = {(n, dict(l).get("le")): v for n, l, v in reg.collect()}
        self.assertEqual(samples[("wait_seconds_bucket", "1")], 1)
        self.assertEqual(samples[("wait_seconds_bucket", "5")], 3)
        self.assertEqual(samples[("wait_seconds_bucket", "+Inf")], 4)
        self.assertEqual(samples[("wait_seconds_count", None)], 4)
        text = reg.exposition()
        self.assertIn('# TYPE wait_seconds histogram', text)
        self.assertIn('wait_seconds_bucket{kind="x",le="+Inf"} 4', text)
        self.assertEqual(reg.kind_of("wait_seconds_bucket"), "counter")

    def test_counter_rejects_negative(self):
        c = Registry().counter("c", "h")
        with self.assertRaises(ValueError):
            c.inc(amount=-1)


class QueryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        db = TSDB()
        for t in range(0, 1801, 10):
            # Counter at 2/s for host a, 1/s for host b, with a reset for b at t=900.
            db.append("req_total", (("host", "a"), ("code", "200")), "counter", t, 2.0 * t)
            b = 1.0 * t if t < 900 else 1.0 * (t - 900)
            db.append("req_total", (("host", "b"), ("code", "500")), "counter", t, b)
            db.append("temp", (("host", "a"),), "gauge", t, 50.0)
            db.append("temp", (("host", "b"),), "gauge", t, 70.0)
        cls.db = db

    def q(self, expr, start=600, end=1800, step=60):
        return query_range(self.db, expr, start, end, step)

    def test_rate_and_reset(self):
        res = self.q('rate(req_total[5m])')
        self.assertTrue(all(abs(v - 2.0) < 1e-9 for v in values(res, {"host": "a", "code": "200"})))
        b = values(res, {"host": "b", "code": "500"})
        # Across the reset the interval that spans it counts as 0 (Prometheus does the
        # same), so the rate dips by one sample's worth instead of going negative.
        self.assertTrue(all(0.95 < v <= 1.0 + 1e-9 for v in b), b)
        self.assertLess(min(b), 1.0)

    def test_sum_by_and_matchers(self):
        self.assertAlmostEqual(values(self.q('sum(rate(req_total[5m]))'))[-1], 3.0)
        res = self.q('sum by (code) (rate(req_total{host=~"a|b", code!="200"}[5m]))')
        self.assertEqual([s["labels"] for s in res["series"]], [{"code": "500"}])
        res2 = self.q('sum(rate(req_total{host="b"}[5m])) by (host)')
        self.assertEqual(res2["series"][0]["labels"], {"host": "b"})

    def test_binary_ops_and_scalars(self):
        ratio = values(self.q('sum(rate(req_total{code="500"}[5m])) / sum(rate(req_total[5m]))'))
        self.assertAlmostEqual(ratio[-1], 1 / 3)
        self.assertEqual(values(self.q('100 - max(temp)'))[-1], 30.0)
        self.assertEqual(values(self.q('-avg(temp) * 2'))[-1], -120.0)
        self.assertEqual(values(self.q('count(temp)'))[0], 2.0)
        self.assertEqual(values(self.q('clamp_max(max(temp), 60)'))[0], 60.0)

    def test_over_time_and_increase(self):
        self.assertAlmostEqual(values(self.q('avg_over_time(temp[10m])'), {"host": "b"})[-1], 70.0)
        inc = values(self.q('increase(req_total{host="a"}[10m])'), {"host": "a", "code": "200"})[-1]
        self.assertAlmostEqual(inc, 1200.0)

    def test_gaps_are_none_not_zero(self):
        res = query_range(self.db, "temp", 0, 4000, 600)
        self.assertIsNone(values(res, {"host": "a"})[-1])

    def test_parse_errors(self):
        for bad in ("rate(x)", "sum(", 'x{a~"b"}', "x[5q]"):
            with self.assertRaises(QueryError):
                query_range(self.db, bad, 0, 60, 60) if bad == "rate(x)" else parse(bad)


class HistogramQuantileTest(unittest.TestCase):
    def test_matches_prometheus_interpolation(self):
        reg = Registry()
        h = reg.histogram("lat", "h", buckets=(1, 2, 4))
        db = TSDB()
        ing = Ingestor(db, reg.kind_of)
        # Each 10 s: observe 10 values: 5 in (0,1], 3 in (1,2], 2 in (2,4].
        for t in range(0, 1201, 10):
            if t:
                for v in [0.5] * 5 + [1.5] * 3 + [3.0] * 2:
                    h.observe(v)
            ing.ingest(t, reg.collect())
        res = query_range(db, 'histogram_quantile(0.5, sum by (le) (rate(lat_bucket[5m])))', 600, 1200, 60)
        self.assertAlmostEqual(values(res)[-1], 1.0)  # rank 5 of 10 lands on the 1.0 boundary
        p90 = values(query_range(db, 'histogram_quantile(0.9, sum by (le) (rate(lat_bucket[5m])))',
                                 600, 1200, 60))[-1]
        self.assertAlmostEqual(p90, 2 + (4 - 2) * (9 - 8) / 2)  # = 3.0
        p999 = values(query_range(db, 'histogram_quantile(0.999, rate(lat_bucket[5m]))', 600, 1200, 60))[-1]
        self.assertLessEqual(p999, 4.0)


class AlertTest(unittest.TestCase):
    def test_for_duration_and_intervals(self):
        db = TSDB()
        for t in range(0, 3601, 60):
            v = 10.0 if 600 <= t < 1500 else (10.0 if 2000 <= t < 2200 else 0.0)
            db.append("x", (), "gauge", t, v)
        rule = AlertRule("High", "max(x)", ">", 5, 300, "warning", "x high")
        ivs = evaluate(rule, db, 0, 3600, 60)
        self.assertEqual(len(ivs), 1)  # the 200 s blip never satisfies for=300 s
        self.assertEqual((ivs[0]["start"], ivs[0]["end"]), (900, 1440))
        self.assertEqual(ivs[0]["peak"], 10.0)


if __name__ == "__main__":
    unittest.main()
