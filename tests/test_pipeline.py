"""Adapter tests: fault injection, determinism, query sanity.

The fault-injection checks are the factory's verification loop: every
scenario must trip the alerts it exists to demonstrate, and the fault-free
day must trip none. Keep EXPECTED in step with sim/scenarios.py.
"""

import sys
import unittest
from pathlib import Path

ADAPTER_DIR = Path(__file__).resolve().parent.parent
CORE = next(p / "core" for p in (ADAPTER_DIR, *ADAPTER_DIR.parents) if (p / "core" / "factory_core").is_dir())
sys.path.insert(0, str(CORE))

from factory_core import alerts, sim  # noqa: E402
from factory_core.loader import load_adapter  # noqa: E402
from factory_core.promql import query_range  # noqa: E402

ADAPTER = load_adapter(ADAPTER_DIR)
META_ALERTS = {"CardinalityCapTripped"}  # pipeline health, not a domain fault

# scenario -> (alert, labels) pairs that must fire; nothing else may (seed 42)
EXPECTED = {
    "normal": set(),
    "traffic_spike": {("ConsumerLagHigh", "job=sessionizer"), ("ConsumerLagHigh", "job=order_enricher"),
                      ("ConsumerLagHigh", "job=payment_ledger"), ("ConsumerLagHigh", "job=user_sync"),
                      ("FreshnessSLOBreached", "table=raw.sessions"), ("FreshnessSLOBreached", "table=raw.orders"),
                      ("FreshnessSLOBreached", "table=raw.payments"), ("FreshnessSLOBreached", "table=dim.users")},
    # the stale raw table makes every table built from it stale; the revenue path stays fresh
    "hot_partition": {("ConsumerLagHigh", "job=sessionizer"), ("FreshnessSLOBreached", "table=raw.sessions"),
                      ("FreshnessSLOBreached", "table=agg.sessions_hourly"),
                      ("FreshnessSLOBreached", "table=agg.active_users_hourly"),
                      ("FreshnessSLOBreached", "table=ml.user_features"),
                      ("FreshnessSLOBreached", "table=mart.exec_dashboard")},
    "bad_deploy": {("ConsumerLagHigh", "job=order_enricher"), ("FreshnessSLOBreached", "table=raw.orders")},
    "backfill": {("SchedulerBacklogged", ""),
                 ("FreshnessSLOBreached", "table=agg.sessions_hourly"),
                 ("FreshnessSLOBreached", "table=agg.revenue_hourly"),
                 ("FreshnessSLOBreached", "table=agg.active_users_hourly"),
                 ("FreshnessSLOBreached", "table=ml.user_features"),
                 ("FreshnessSLOBreached", "table=mart.exec_dashboard")},
    # dead-lettered rows trip the row-count check; jobs refuse to build from dim.users and give up;
    # tables downstream of it go stale until the fix replays the dead-letter queue
    "schema_change": {("DeadLetterRateHigh", "job=user_sync"), ("QualityCheckFailing", "table=dim.users"),
                      ("BatchRunFailed", "job=agg.active_users_hourly"), ("BatchRunFailed", "job=ml.user_features"),
                      ("FreshnessSLOBreached", "table=agg.active_users_hourly"),
                      ("FreshnessSLOBreached", "table=ml.user_features"),
                      ("FreshnessSLOBreached", "table=mart.exec_dashboard")},
    # late events are detected and reprocessed without breaking any freshness target
    "late_data": {("LateDataArriving", "topic=page_views")},
    "incident": {("ConsumerLagHigh", "job=sessionizer"), ("FreshnessSLOBreached", "table=raw.sessions"),
                 ("DeadLetterRateHigh", "job=user_sync"), ("QualityCheckFailing", "table=dim.users"),
                 ("BatchRunFailed", "job=agg.active_users_hourly"), ("BatchRunFailed", "job=ml.user_features"),
                 ("SchedulerBacklogged", ""), ("LateDataArriving", "topic=page_views"),
                 ("FreshnessSLOBreached", "table=agg.sessions_hourly"),
                 ("FreshnessSLOBreached", "table=agg.revenue_hourly"),
                 ("FreshnessSLOBreached", "table=agg.active_users_hourly"),
                 ("FreshnessSLOBreached", "table=ml.user_features"),
                 ("FreshnessSLOBreached", "table=mart.exec_dashboard")},
}

_runs = {}


def run(scenario, seed=42):
    if (scenario, seed) not in _runs:
        _runs[scenario, seed] = sim.run(ADAPTER, scenario, seed=seed, topology=False)
    return _runs[scenario, seed]


def fired(scenario, seed=42):
    r = run(scenario, seed)
    return {(a["alert"], ",".join(f"{k}={v}" for k, v in sorted(a["labels"].items())))
            for a in alerts.evaluate_all(ADAPTER.alert_rules(), r.tsdb, 0, r.end)
            if a["alert"] not in META_ALERTS}


class FaultInjectionTest(unittest.TestCase):
    def test_every_scenario_has_an_expectation(self):
        self.assertEqual(set(ADAPTER.scenarios()), set(EXPECTED))

    def test_each_scenario_trips_exactly_its_alerts(self):
        for scenario, expected in EXPECTED.items():
            with self.subTest(scenario=scenario):
                self.assertEqual(fired(scenario), expected)

    def test_normal_day_is_quiet_on_other_seeds(self):
        for seed in (1, 2, 3):
            with self.subTest(seed=seed):
                self.assertEqual(fired("normal", seed), set())

    def test_hot_partition_lags_only_the_hot_partition(self):
        r = run("hot_partition")
        res = query_range(r.tsdb, 'max_over_time(pipeline_consumer_lag_seconds{job="sessionizer"}[6h])',
                          r.end, r.end, 60)
        worst = {s["labels"]["partition"]: s["values"][-1] for s in res["series"]}
        self.assertGreater(worst["5"], 600)
        self.assertTrue(all(v < 60 for p, v in worst.items() if p != "5"), worst)

    def test_freshness_recovers_after_each_fault(self):
        for scenario in ("traffic_spike", "hot_partition", "bad_deploy", "backfill", "schema_change", "late_data"):
            with self.subTest(scenario=scenario):
                r = run(scenario)
                res = query_range(r.tsdb, "max(pipeline_table_freshness_seconds / "
                                          "pipeline_table_freshness_slo_seconds)", r.end, r.end, 60)
                self.assertLess(res["series"][0]["values"][-1], 1)

    def test_lag_recovers_after_each_fault(self):
        for scenario in ("traffic_spike", "hot_partition", "bad_deploy"):
            with self.subTest(scenario=scenario):
                r = run(scenario)
                res = query_range(r.tsdb, "max(pipeline_consumer_lag_seconds)", r.end, r.end, 60)
                self.assertLess(res["series"][0]["values"][-1], 60)


class CardinalityTest(unittest.TestCase):
    def test_per_run_label_stays_under_budget_on_a_normal_day(self):
        self.assertEqual(run("normal").ingestor.dropped, {})

    def test_backfill_and_reprocessing_trip_the_per_run_cap(self):
        r = run("incident")
        self.assertEqual(set(r.ingestor.dropped), {"pipeline_batch_run_duration_seconds"})
        stored = query_range(r.tsdb, "count(pipeline_batch_run_duration_seconds)", r.end, r.end, 60)
        self.assertEqual(stored["series"][0]["values"][-1], 200)
        tripped = {a["labels"].get("metric") for a in alerts.evaluate_all(ADAPTER.alert_rules(), r.tsdb, 0, r.end)
                   if a["alert"] == "CardinalityCapTripped"}
        self.assertEqual(tripped, {"pipeline_batch_run_duration_seconds"})


class WarehouseTest(unittest.TestCase):
    def test_normal_day_tables_fresh_and_complete(self):
        r = run("normal")
        fresh = query_range(r.tsdb, 'max(max_over_time(pipeline_table_freshness_seconds{table=~"raw[.].*|dim[.].*"}[24h]))', r.end, r.end, 60)
        self.assertLess(fresh["series"][0]["values"][-1], 2 * 60)   # one commit interval plus a scrape
        done = query_range(r.tsdb, "min(pipeline_table_partition_completeness_ratio)", 3600, r.end, 300)
        self.assertGreater(min(v for v in done["series"][0]["values"] if v is not None), 0.999)

    def test_one_hot_partition_holds_back_the_whole_table(self):
        r = run("hot_partition")
        fresh = query_range(r.tsdb, 'max_over_time(pipeline_table_freshness_seconds{table=~"raw[.].*|dim[.].*"}[6h])', r.end, r.end, 60)
        worst = {s["labels"]["table"]: s["values"][-1] for s in fresh["series"]}
        self.assertGreater(worst["raw.sessions"], 1800)
        self.assertTrue(all(v < 120 for t, v in worst.items() if t != "raw.sessions"), worst)

    def test_rows_match_processed_events(self):
        r = run("normal")
        m = r.model
        landed = m.m_rows.get("raw.orders")
        processed = m.m_consumed.get("order_enricher")
        self.assertAlmostEqual(landed, processed, delta=processed * 0.01)


class BatchTest(unittest.TestCase):
    def test_partitions_build_in_dependency_order(self):
        """No derived partition may be built before its inputs had that hour."""
        from sim import batch, pipeline
        from factory_core.adapter import Scenario
        sc = Scenario("t", "", 6 * 3600)
        model = pipeline.Pipeline(sc, 42)
        violations = []
        original = model._finish

        def checked(run):
            if run.kind == "scheduled":
                for name in batch.BATCH_JOBS[run.job][0]:
                    if not model.tables[name].has_hour(run.hour):
                        violations.append((run.job, run.hour, name))
            original(run)

        model._finish = checked
        for t in range(10, sc.duration_s + 1, 10):
            model.step(t, 10)
        self.assertEqual(violations, [])
        self.assertEqual(model.tables["mart.exec_dashboard"].watermark, 5 * 3600)

    def test_low_priority_backfill_stops_starving_hourly_runs(self):
        r = run("backfill")
        res = query_range(r.tsdb, 'max(pipeline_scheduler_oldest_queued_seconds{kind="scheduled"})', 0, r.end, 60)
        vals = res["series"][0]["values"]
        during = max(v for i, v in enumerate(vals) if 2 * 60 <= i <= 210)
        after = max(v for i, v in enumerate(vals) if i >= 240)
        self.assertGreater(during, 1800)
        self.assertLess(after, 900)   # running backfill jobs aren't pre-empted, so a short wait remains
        backlog = query_range(r.tsdb, 'sum(pipeline_scheduler_queued_runs{kind="backfill"})', r.end, r.end, 60)
        self.assertLess(backlog["series"][0]["values"][-1], 168)  # it keeps draining in the background

    def test_normal_day_partitions_arrive_within_an_hour(self):
        r = run("normal")
        p99 = query_range(r.tsdb, "histogram_quantile(0.99, sum by (le) "
                                  "(rate(pipeline_partition_delay_seconds_bucket[24h])))", r.end, r.end, 60)
        self.assertLess(p99["series"][0]["values"][-1], 3600)


class DataFaultTest(unittest.TestCase):
    def test_replayed_dead_letters_restore_every_hour(self):
        r = run("schema_change")
        m = r.model
        users = m.tables["dim.users"]
        hit = [h for h in range(1, 4)]
        self.assertTrue(all(users.completeness(h) >= 0.999 for h in hit), [users.completeness(h) for h in hit])
        self.assertEqual(m.jobs["user_sync"].dlq, {})
        self.assertFalse(any(m.gave_up.values()), m.gave_up)
        self.assertTrue(any("replayed" in e["text"] for e in m.events))

    def test_quality_gate_blocks_builds_from_incomplete_input(self):
        r = run("schema_change")
        failed = query_range(r.tsdb, 'sum by (job) (increase(pipeline_batch_runs_total'
                                     '{kind="scheduled",outcome="failed"}[6h]))', r.end, r.end, 60)
        jobs = {s["labels"]["job"] for s in failed["series"] if s["values"][-1] and s["values"][-1] >= 1}
        # exactly the jobs that read dim.users; jobs that don't read it are unaffected
        self.assertEqual(jobs, {"agg.active_users_hourly", "ml.user_features"})

    def test_late_events_reprocess_built_partitions(self):
        r = run("late_data")
        late = query_range(r.tsdb, 'sum(increase(pipeline_late_events_total{topic="page_views"}[6h]))',
                           r.end, r.end, 60)["series"][0]["values"][-1]
        rebuilt = query_range(r.tsdb, 'sum(increase(pipeline_batch_runs_total{kind="reprocess",outcome="success"}[6h]))',
                              r.end, r.end, 60)["series"][0]["values"][-1]
        self.assertGreater(late, 10_000)
        self.assertGreater(rebuilt, 10)
        self.assertEqual(r.model.outdated, {})


class DeterminismTest(unittest.TestCase):
    def test_same_seed_same_data(self):
        expr = "sum by (job) (rate(pipeline_events_consumed_total[5m]))"
        a, b = (query_range(sim.run(ADAPTER, "bad_deploy", seed=7, topology=False, duration_s=3 * 3600).tsdb,
                            expr, 0, 3 * 3600, 60) for _ in range(2))
        self.assertEqual(a, b)

    def test_every_panel_query_returns_data(self):
        r = run("normal")
        for panel in ADAPTER.panels():
            if panel.signal == "ingestion":
                continue
            for q in panel.queries:
                with self.subTest(panel=panel.id, query=q.label):
                    res = query_range(r.tsdb, q.expr, 0, r.end, 300)
                    self.assertTrue(any(v is not None for s in res["series"] for v in s["values"]))


if __name__ == "__main__":
    unittest.main()
