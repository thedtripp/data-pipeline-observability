"""Simulated data pipeline: event topics, stream processors, warehouse tables.

Apps publish events to partitioned topics (Kafka-style). Each stream job is a
consumer group that reads every partition of one topic at a fixed per-partition
capacity. Whatever it can't process waits, and the age of the oldest waiting
event is that partition's consumer lag.

Each stream job writes what it processed into a warehouse table partitioned by
event hour, committing once a minute. Hourly batch jobs (sim/batch.py) build
derived tables from those, in dependency order. A table's freshness is the age of its
committed watermark: everything before the watermark has landed. Because the
watermark is the minimum over the job's partitions, one slow partition holds
the whole table back. Completeness of an hourly partition compares rows landed
with the producers' own audit counts for that hour.

Deterministic per seed: all randomness comes from one random.Random.
"""

from __future__ import annotations

import math
import random
from collections import deque

from factory_core.metrics import Registry

from sim import batch

PARTITIONS = 8
H = 3600

# topic -> events/s at load 1.0 (the daily peak is about 1.15)
TOPICS = {
    "page_views": 900.0,
    "orders": 60.0,
    "payments": 50.0,
    "user_updates": 20.0,
}

# stream job -> (topic it reads, events/s one partition can process,
#                table it writes, rows written per event)
STREAM_JOBS = {
    "sessionizer": ("page_views", 200.0, "raw.sessions", 0.05),
    "order_enricher": ("orders", 14.0, "raw.orders", 1.0),
    "payment_ledger": ("payments", 12.0, "raw.payments", 1.0),
    "user_sync": ("user_updates", 5.0, "dim.users", 1.0),
}
COMMIT_EVERY_S = 60       # stream sinks commit to the warehouse once a minute
RAW_FRESHNESS_SLO_S = 600

MALFORMED_P = 2e-5        # background rate of events that fail to parse
LAG_SLO_S = 120           # consumer lag target for every stream job


class Partition:
    def __init__(self, index: int, weight: float):
        self.index = index
        self.weight = weight
        self.backlog = deque()   # [arrival_t, count], oldest first
        self.waiting = 0

    def lag_s(self, now: int) -> int:
        return now - self.backlog[0][0] if self.backlog else 0


class Table:
    """A warehouse table partitioned by event hour."""

    def __init__(self, name: str, slo_s: int, kind: str):
        self.name, self.slo_s, self.kind = name, slo_s, kind
        self.watermark = 0        # everything with event time before this has landed
        self.expected = {}        # hour -> events the producers say they sent
        self.landed = {}          # hour -> events that reached the table
        self.built = set()        # derived tables: hours whose partition is built

    def freshness_s(self, now: int) -> int:
        return now - self.watermark

    def has_hour(self, hour: int) -> bool:
        """Is this hour's partition complete enough for a batch job to read?"""
        if self.kind == "derived":
            return hour in self.built
        return self.watermark >= (hour + 1) * H

    def completeness(self, hour: int):
        if self.kind == "derived":
            return 1.0 if hour in self.built else 0.0
        exp = self.expected.get(hour, 0)
        return None if exp == 0 else min(1.0, self.landed.get(hour, 0) / exp)

    def forget_before(self, hour: int):
        for d in (self.expected, self.landed):
            for h in [h for h in d if h < hour]:
                del d[h]


class StreamJob:
    def __init__(self, name: str, topic: str, capacity: float, weights, table, rows_per_event):
        self.name, self.topic, self.capacity = name, topic, capacity
        self.partitions = [Partition(i, w) for i, w in enumerate(weights)]
        self.utilization = 0.0
        self.speed = 1.0          # 1.0 normally; a bad deploy lowers it
        self.table, self.rows_per_event = table, rows_per_event
        self.uncommitted = 0      # events processed since the last commit

    def watermark(self, now: int) -> int:
        """Event time before which every partition has processed everything."""
        return min((p.backlog[0][0] - 1 if p.backlog else now) for p in self.partitions)


class Pipeline:
    def __init__(self, scenario, seed: int):
        self.scenario = scenario
        self.rng = random.Random(seed)
        self.t = 0
        self.events = []
        self._active = set()
        self._backfills = set()
        self.gave_up = set()      # derived tables with a partition that exhausted its retries

        skew = {t: self._weights() for t in TOPICS}
        self.tables = {}
        self.jobs = {}
        for name, (topic, cap, table, rows) in STREAM_JOBS.items():
            self.tables[table] = Table(table, RAW_FRESHNESS_SLO_S, "raw")
            self.jobs[name] = StreamJob(name, topic, cap, skew[topic], self.tables[table], rows)
        for name in batch.BATCH_JOBS:
            self.tables[name] = Table(name, batch.DERIVED_FRESHNESS_SLO_S, "derived")
        self.scheduler = batch.Scheduler()

        r = self.registry = Registry()
        self.m_produced = r.counter("pipeline_events_produced_total", "Events published", ("topic",))
        self.m_consumed = r.counter("pipeline_events_consumed_total", "Events processed", ("job",))
        self.m_failed = r.counter("pipeline_events_failed_total",
                                  "Events sent to the dead-letter queue", ("job", "reason"))
        self.m_lag = r.gauge("pipeline_consumer_lag_seconds",
                             "Age of the oldest unprocessed event", ("job", "partition"))
        self.m_backlog = r.gauge("pipeline_consumer_lag_events", "Events waiting", ("job",))
        self.m_util = r.gauge("pipeline_processor_utilization_ratio",
                              "Processed / capacity over the last scrape interval", ("job",))
        self.m_rows = r.counter("pipeline_rows_written_total", "Rows committed to the warehouse", ("table",))
        self.m_fresh = r.gauge("pipeline_table_freshness_seconds",
                               "Age of the table's committed watermark", ("table",))
        self.m_slo = r.gauge("pipeline_table_freshness_slo_seconds", "Freshness target", ("table",))
        self.m_complete = r.gauge("pipeline_table_partition_completeness_ratio",
                                  "Rows landed / producer audit count, for the last closed hour", ("table",))
        self.m_runs = r.counter("pipeline_batch_runs_total", "Batch run attempts by outcome",
                                ("job", "kind", "outcome"))
        self.m_slots_busy = r.gauge("pipeline_scheduler_slots_busy", "Worker slots running a batch job")
        self.m_slots = r.gauge("pipeline_scheduler_slots_total", "Worker slots")
        self.m_queued = r.gauge("pipeline_scheduler_queued_runs", "Runs ready and waiting for a slot", ("kind",))
        self.m_oldest = r.gauge("pipeline_scheduler_oldest_queued_seconds",
                                "How long the oldest ready run has waited for a slot", ("kind",))
        self.m_delay = r.histogram("pipeline_partition_delay_seconds",
                                   "Hour close to derived partition built (scheduled runs)", ("table",),
                                   (900, 1200, 1800, 2700, 3600, 5400, 7200, 10800))
        for topic in TOPICS:
            self.m_produced.inc(topic, amount=0)
        for job in self.jobs:
            self.m_consumed.inc(job, amount=0)
            self.m_failed.inc(job, "malformed", amount=0)
        for table in self.tables.values():
            self.m_rows.inc(table.name, amount=0)
            self.m_slo.set(table.slo_s, table.name)
        for job in batch.BATCH_JOBS:
            for outcome in ("success", "retry", "failed"):
                self.m_runs.inc(job, "scheduled", outcome, amount=0)
        self.m_slots.set(self.scheduler.slots)
        self._export()

    def _weights(self):
        w = [self.rng.uniform(0.9, 1.1) for _ in range(PARTITIONS)]
        s = sum(w)
        return [x / s for x in w]

    # -- helpers ------------------------------------------------------------
    def _event(self, kind, text):
        self.events.append({"t": self.t, "kind": kind, "text": text})

    def _count(self, lam: float) -> int:
        """Poisson-ish count: exact for small means, normal approximation above."""
        if lam <= 0:
            return 0
        if lam > 50:
            return max(0, round(self.rng.gauss(lam, math.sqrt(lam))))
        limit, k, p = math.exp(-lam), 0, 1.0
        while True:
            p *= self.rng.random()
            if p <= limit:
                return k
            k += 1

    def _faults(self, kind):
        return self.scenario.faults_of(kind, self.t)

    # -- simulation -----------------------------------------------------------
    def step(self, t: int, dt: int):
        self.t = t
        self._fault_edges()
        load = self.scenario.load_at(t)
        for job in self.jobs.values():
            self._produce_and_consume(job, load, dt)
            if t % COMMIT_EVERY_S == 0:
                self._commit(job)
        if t % H == 0:
            for table in self.tables.values():
                table.forget_before(t // H - 30)
        self._schedule(t)
        self._export()

    # -- batch ----------------------------------------------------------------
    def _schedule(self, t):
        sch = self.scheduler
        if t % H == batch.GRACE_S and t >= H + batch.GRACE_S:
            for job in batch.BATCH_JOBS:
                sch.submit(batch.Run(job, t // H - 1))
        for run in [r for r in sch.running if r.finishes_at <= t]:
            sch.running.remove(run)
            self._finish(run)
        for run in list(sch.waiting):
            inputs = batch.BATCH_JOBS[run.job][0]
            if t >= run.not_before and (run.kind == "backfill" or
                                        all(self.tables[i].has_hour(run.hour) for i in inputs)):
                sch.waiting.remove(run)
                run.queued_at = t
                sch.queue.append(run)
        sch.queue.sort(key=sch.priority)
        while sch.queue and len(sch.running) < sch.slots:
            run = sch.queue.pop(0)
            minutes = batch.BATCH_JOBS[run.job][1] * self.rng.uniform(0.8, 1.25)
            run.finishes_at = t + round(minutes * 60)
            sch.running.append(run)

    def _finish(self, run):
        table = self.tables[run.job]
        if self.rng.random() >= self._fail_p(run):
            self.m_runs.inc(run.job, run.kind, "success")
            if run.kind == "scheduled":
                table.built.add(run.hour)
                self.m_rows.inc(run.job, amount=batch.BATCH_JOBS[run.job][2])
                self.m_delay.observe(self.t - (run.hour + 1) * H, run.job)
                self._advance(table)
            return
        if run.attempt < batch.MAX_ATTEMPTS:
            self.m_runs.inc(run.job, run.kind, "retry")
            self.scheduler.submit(batch.Run(run.job, run.hour, run.kind, run.attempt + 1,
                                            self.t + batch.RETRY_AFTER_S))
        else:
            self.m_runs.inc(run.job, run.kind, "failed")
            self.gave_up.add(run.job)
            self._event("failure", f"{run.job} gave up on {run.hour % 24:02d}:00 after {run.attempt} attempts")

    def _fail_p(self, run):
        return batch.TRANSIENT_FAIL_P

    def _advance(self, table):
        h = table.watermark // H
        while h in table.built:
            h += 1
        table.watermark = h * H

    def _commit(self, job):
        table = job.table
        rows = round(job.uncommitted * job.rows_per_event)
        if rows:
            self.m_rows.inc(table.name, amount=rows)
        job.uncommitted = 0
        table.watermark = job.watermark(self.t)

    def _fault_edges(self):
        active = {(f.kind, f.start, f.end) for f in self.scenario.faults if f.active(self.t)}
        for f in self.scenario.faults:
            key = (f.kind, f.start, f.end)
            if key in active and key not in self._active:
                self._event(*self._describe(f, True))
            elif key not in active and key in self._active:
                self._event(*self._describe(f, False))
        self._active = active
        for f in self.scenario.faults:
            key = (f.kind, f.start, f.end)
            if f.kind == "backfill" and key in active and key not in self._backfills:
                self._backfills.add(key)
                for i in range(f.params["hours"]):
                    self.scheduler.submit(batch.Run(f.params["job"], -1 - i, "backfill"))
            if f.kind == "backfill" and key in self._backfills and key not in active:
                self.scheduler.backfill_low_priority = True
        for job in self.jobs.values():
            job.speed = 1.0
        for f in self._faults("bad_deploy"):
            self.jobs[f.params["job"]].speed = f.params["speed"]

    def _describe(self, f, starting):
        p = f.params
        if f.kind == "backfill":
            return (("load", f"7-day backfill of {p['job']} launched at normal priority ({p['hours']} runs)")
                    if starting else ("mitigation", "On-call moves the backfill to low priority"))
        if f.kind == "hot_partition":
            return (("fault", f"Hot key: {p['share']:.0%} of {p['topic']} now lands on partition {p['partition']}")
                    if starting else ("recovery", f"{p['topic']} key skew fixed (new partitioner rolled out)"))
        if f.kind == "bad_deploy":
            return (("fault", f"{p['job']} deploy ships a slow code path ({p['speed']:.0%} of normal speed)")
                    if starting else ("mitigation", f"{p['job']} deploy rolled back"))
        return ("fault" if starting else "recovery", f"{f.kind} {'starts' if starting else 'ends'}")

    def _shares(self, job):
        shares = [p.weight for p in job.partitions]
        for f in self._faults("hot_partition"):
            if f.params["topic"] == job.topic:
                hot, share = f.params["partition"], f.params["share"]
                rest = sum(s for i, s in enumerate(shares) if i != hot)
                shares = [share if i == hot else s / rest * (1 - share) for i, s in enumerate(shares)]
        return shares

    def _produce_and_consume(self, job, load, dt):
        rate = TOPICS[job.topic] * load
        shares = self._shares(job)
        cap = job.capacity * job.speed * dt
        processed = 0
        for part, share in zip(job.partitions, shares):
            n = self._count(rate * share * dt)
            if n:
                part.backlog.append([self.t, n])
                part.waiting += n
                self.m_produced.inc(job.topic, amount=n)
                hour = self.t // H
                job.table.expected[hour] = job.table.expected.get(hour, 0) + n
            budget = int(cap * self.rng.uniform(0.92, 1.05))
            while budget and part.backlog:
                chunk = part.backlog[0]
                take = min(budget, chunk[1])
                hour = chunk[0] // H
                job.table.landed[hour] = job.table.landed.get(hour, 0) + take
                chunk[1] -= take
                budget -= take
                part.waiting -= take
                processed += take
                if chunk[1] == 0:
                    part.backlog.popleft()
        bad = self._count(processed * MALFORMED_P)
        self.m_consumed.inc(job.name, amount=processed - bad)
        job.uncommitted += processed - bad
        if bad:
            self.m_failed.inc(job.name, "malformed", amount=bad)
        job.utilization = processed / (job.capacity * job.speed * dt * PARTITIONS)

    def _export(self):
        for job in self.jobs.values():
            for p in job.partitions:
                self.m_lag.set(p.lag_s(self.t), job.name, str(p.index))
            self.m_backlog.set(sum(p.waiting for p in job.partitions), job.name)
            self.m_util.set(round(job.utilization, 4), job.name)
        last_closed = self.t // H - 1
        for table in self.tables.values():
            self.m_fresh.set(table.freshness_s(self.t), table.name)
            if table.kind == "raw":
                c = table.completeness(last_closed)
                self.m_complete.set(1.0 if c is None else round(c, 4), table.name)
        sch = self.scheduler
        self.m_slots_busy.set(len(sch.running))
        for kind in ("scheduled", "backfill"):
            self.m_queued.set(sum(1 for r in sch.queue if r.kind == kind), kind)
            self.m_oldest.set(sch.oldest_queued_s(self.t, kind), kind)
