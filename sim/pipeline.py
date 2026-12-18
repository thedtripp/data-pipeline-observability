"""Simulated data pipeline: event topics, stream processors and their lag.

Apps publish events to partitioned topics (Kafka-style). Each stream job is a
consumer group that reads every partition of one topic at a fixed per-partition
capacity. Whatever it can't process waits, and the age of the oldest waiting
event is that partition's consumer lag.

Deterministic per seed: all randomness comes from one random.Random.
"""

from __future__ import annotations

import math
import random
from collections import deque

from factory_core.metrics import Registry

PARTITIONS = 8
H = 3600

# topic -> events/s at load 1.0 (the daily peak is about 1.15)
TOPICS = {
    "page_views": 900.0,
    "orders": 60.0,
    "payments": 50.0,
    "user_updates": 20.0,
}

# stream job -> (topic it reads, events/s one partition can process)
STREAM_JOBS = {
    "sessionizer": ("page_views", 200.0),
    "order_enricher": ("orders", 14.0),
    "payment_ledger": ("payments", 12.0),
    "user_sync": ("user_updates", 5.0),
}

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


class StreamJob:
    def __init__(self, name: str, topic: str, capacity: float, weights):
        self.name, self.topic, self.capacity = name, topic, capacity
        self.partitions = [Partition(i, w) for i, w in enumerate(weights)]
        self.utilization = 0.0
        self.speed = 1.0          # 1.0 normally; a bad deploy lowers it


class Pipeline:
    def __init__(self, scenario, seed: int):
        self.scenario = scenario
        self.rng = random.Random(seed)
        self.t = 0
        self.events = []
        self._active = set()

        skew = {t: self._weights() for t in TOPICS}
        self.jobs = {name: StreamJob(name, topic, cap, skew[topic])
                     for name, (topic, cap) in STREAM_JOBS.items()}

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
        for topic in TOPICS:
            self.m_produced.inc(topic, amount=0)
        for job in self.jobs:
            self.m_consumed.inc(job, amount=0)
            self.m_failed.inc(job, "malformed", amount=0)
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
        self._export()

    def _fault_edges(self):
        active = {(f.kind, f.start, f.end) for f in self.scenario.faults if f.active(self.t)}
        for f in self.scenario.faults:
            key = (f.kind, f.start, f.end)
            if key in active and key not in self._active:
                self._event(*self._describe(f, True))
            elif key not in active and key in self._active:
                self._event(*self._describe(f, False))
        self._active = active
        for job in self.jobs.values():
            job.speed = 1.0
        for f in self._faults("bad_deploy"):
            self.jobs[f.params["job"]].speed = f.params["speed"]

    def _describe(self, f, starting):
        p = f.params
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
            budget = int(cap * self.rng.uniform(0.92, 1.05))
            while budget and part.backlog:
                chunk = part.backlog[0]
                take = min(budget, chunk[1])
                chunk[1] -= take
                budget -= take
                part.waiting -= take
                processed += take
                if chunk[1] == 0:
                    part.backlog.popleft()
        bad = self._count(processed * MALFORMED_P)
        self.m_consumed.inc(job.name, amount=processed - bad)
        if bad:
            self.m_failed.inc(job.name, "malformed", amount=bad)
        job.utilization = processed / (job.capacity * job.speed * dt * PARTITIONS)

    def _export(self):
        for job in self.jobs.values():
            for p in job.partitions:
                self.m_lag.set(p.lag_s(self.t), job.name, str(p.index))
            self.m_backlog.set(sum(p.waiting for p in job.partitions), job.name)
            self.m_util.set(round(job.utilization, 4), job.name)
