"""Simulation driver: steps an adapter's model and scrapes it on an interval.

Deterministic: the adapter model receives a seeded ``random.Random``-backed
seed, and the driver itself uses no randomness or wall-clock input, so the
same (adapter, scenario, seed) always produces the same TSDB contents.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .ingest import Ingestor
from .tsdb import TSDB

DEFAULT_SCRAPE_INTERVAL = 10


@dataclass
class RunResult:
    adapter: object
    scenario: object
    seed: int
    scrape_interval: int
    model: object
    tsdb: TSDB
    ingestor: Ingestor
    snapshots: list = field(default_factory=list)  # [(t, topology dict)]
    events: list = field(default_factory=list)
    traces: list = field(default_factory=list)
    wall_seconds: float = 0.0
    scrapes: int = 0

    @property
    def start(self) -> int:
        return 0

    @property
    def end(self) -> int:
        return self.tsdb.max_t

    def timing(self) -> dict:
        samples = self.ingestor.ingested
        return {
            "wall_seconds": round(self.wall_seconds, 3),
            "scrapes": self.scrapes,
            "samples_ingested": samples,
            "samples_dropped": sum(self.ingestor.dropped.values()),
            "samples_per_second": round(samples / self.wall_seconds) if self.wall_seconds else None,
            "simulated_seconds": self.scenario.duration_s,
        }


def run(adapter, scenario_name=None, seed=42, scrape_interval=DEFAULT_SCRAPE_INTERVAL,
        duration_s=None, topology=True, cardinality_caps=None) -> RunResult:
    scenarios = adapter.scenarios()
    scenario = scenarios[scenario_name or adapter.default_scenario]
    if duration_s is not None:
        scenario.duration_s = duration_s
    model = adapter.build_model(scenario, seed)
    tsdb = TSDB()
    caps = dict(adapter.cardinality_caps)
    caps.update(cardinality_caps or {})
    ingestor = Ingestor(tsdb, model.registry.kind_of, caps=caps)
    result = RunResult(adapter, scenario, seed, scrape_interval, model, tsdb, ingestor)

    topo_every = adapter.topology_interval_s
    began = time.perf_counter()
    t = 0
    while t <= scenario.duration_s:
        if t > 0:
            model.step(t, scrape_interval)
        ingestor.ingest(t, model.registry.collect())
        result.scrapes += 1
        if topology and t % topo_every == 0:
            result.snapshots.append((t, adapter.topology(model)))
        t += scrape_interval
    result.wall_seconds = time.perf_counter() - began
    result.events = list(getattr(model, "events", []))
    result.traces = list(adapter.traces(model))
    return result
