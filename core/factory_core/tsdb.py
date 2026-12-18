"""In-memory time-series storage with tiered retention and downsampling on write.

Every series keeps three tiers (defaults from the spec):

    raw   : 10 s resolution,  7 days retention   (60,480 points max)
    1m    : 60 s rollups,    30 days retention   (43,200 points max)
    1h    : 3600 s rollups,  13 months retention ( 9,490 points max)

Each tier is a fixed-capacity ring buffer, so memory per series is bounded no
matter how long the simulation runs. Rollups are computed as samples arrive
(no background compaction): a sample lands in the raw tier and updates the
open bucket of each rollup tier; when a sample crosses a bucket boundary the
finished bucket is written to that tier.

Rollup semantics, chosen per storage kind:
  * counter -> last value in the bucket (rate() still works on rollups)
  * gauge   -> mean of the bucket (spikes shorter than the bucket are smoothed;
               see README "Tradeoffs")
"""

from __future__ import annotations

import bisect
from array import array
from dataclasses import dataclass

DAY = 86400


@dataclass(frozen=True)
class TierSpec:
    name: str
    resolution: int  # seconds
    retention: int  # seconds

    @property
    def capacity(self) -> int:
        return self.retention // self.resolution


DEFAULT_TIERS = (
    TierSpec("raw", 10, 7 * DAY),
    TierSpec("1m", 60, 30 * DAY),
    TierSpec("1h", 3600, 395 * DAY),  # ~13 months
)


class RingBuffer:
    """Fixed-capacity (timestamp, value) buffer. Grows lazily up to capacity,
    then overwrites the oldest point. Timestamps must be appended in order."""

    __slots__ = ("capacity", "ts", "vals", "head", "full")

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.ts = array("q")
        self.vals = array("d")
        self.head = 0  # index of the oldest point once full
        self.full = False

    def __len__(self):
        return len(self.ts)

    def append(self, t: int, v: float) -> None:
        if not self.full:
            self.ts.append(t)
            self.vals.append(v)
            if len(self.ts) == self.capacity:
                self.full = True
            return
        self.ts[self.head] = t
        self.vals[self.head] = v
        self.head = (self.head + 1) % self.capacity

    def oldest(self):
        if not self.ts:
            return None
        return self.ts[self.head] if self.full else self.ts[0]

    def range(self, start: int, end: int):
        """Points with start <= t <= end, oldest first, as two lists."""
        if not self.ts:
            return [], []
        if not self.full or self.head == 0:
            segments = ((0, len(self.ts)),)
        else:
            segments = ((self.head, len(self.ts)), (0, self.head))
        out_t, out_v = [], []
        for lo, hi in segments:
            i = bisect.bisect_left(self.ts, start, lo, hi)
            j = bisect.bisect_right(self.ts, end, lo, hi)
            out_t.extend(self.ts[i:j])
            out_v.extend(self.vals[i:j])
        return out_t, out_v


class _RollupTier:
    __slots__ = ("spec", "buf", "kind", "bucket", "acc_sum", "acc_n", "last_t", "last_v")

    def __init__(self, spec: TierSpec, kind: str):
        self.spec = spec
        self.buf = RingBuffer(spec.capacity)
        self.kind = kind
        self.bucket = None
        self.acc_sum = 0.0
        self.acc_n = 0
        self.last_t = 0
        self.last_v = 0.0

    def add(self, t: int, v: float) -> None:
        b = t // self.spec.resolution
        if self.bucket is not None and b != self.bucket:
            self._flush()
        self.bucket = b
        self.acc_sum += v
        self.acc_n += 1
        self.last_t = t
        self.last_v = v

    def _pending_value(self):
        if self.kind == "counter":
            return self.last_v
        return self.acc_sum / self.acc_n

    def _flush(self) -> None:
        if self.acc_n:
            self.buf.append(self.last_t, self._pending_value())
        self.acc_sum = 0.0
        self.acc_n = 0

    def range(self, start: int, end: int):
        ts, vs = self.buf.range(start, end)
        # Include the still-open bucket so recent data is visible on rollup tiers.
        if self.acc_n and start <= self.last_t <= end:
            ts.append(self.last_t)
            vs.append(self._pending_value())
        return ts, vs

    def oldest(self):
        o = self.buf.oldest()
        return o if o is not None else (self.last_t if self.acc_n else None)


class Series:
    __slots__ = ("name", "labels", "kind", "raw", "rollups")

    def __init__(self, name: str, labels: tuple, kind: str, tiers=DEFAULT_TIERS):
        self.name = name
        self.labels = labels
        self.kind = kind
        self.raw = RingBuffer(tiers[0].capacity)
        self.rollups = [_RollupTier(spec, kind) for spec in tiers[1:]]

    def append(self, t: int, v: float) -> None:
        self.raw.append(t, v)
        for tier in self.rollups:
            tier.add(t, v)

    def tier_range(self, tier_index: int, start: int, end: int):
        if tier_index == 0:
            return self.raw.range(start, end)
        return self.rollups[tier_index - 1].range(start, end)

    def tier_oldest(self, tier_index: int):
        if tier_index == 0:
            return self.raw.oldest()
        return self.rollups[tier_index - 1].oldest()


class TSDB:
    def __init__(self, tiers=DEFAULT_TIERS):
        self.tiers = tiers
        self.series: dict = {}  # (name, labels) -> Series
        self.by_name: dict = {}  # name -> list[Series]
        self.max_t = 0
        self.min_t = None
        self.samples_written = 0

    def append(self, name: str, labels: tuple, kind: str, t: int, v: float) -> None:
        key = (name, labels)
        s = self.series.get(key)
        if s is None:
            s = self.series[key] = Series(name, labels, kind, self.tiers)
            self.by_name.setdefault(name, []).append(s)
        s.append(t, v)
        self.samples_written += 1
        if t > self.max_t:
            self.max_t = t
        if self.min_t is None:
            self.min_t = t

    def has_series(self, name: str, labels: tuple) -> bool:
        return (name, labels) in self.series

    def select(self, name: str, matchers=()):
        """Series whose name matches and whose labels satisfy every matcher.
        A matcher is a callable(labels_dict) -> bool."""
        out = []
        for s in self.by_name.get(name, ()):
            if matchers:
                d = dict(s.labels)
                if not all(m(d) for m in matchers):
                    continue
            out.append(s)
        return out

    def choose_tier(self, start: int, step: int) -> int:
        """Coarsest tier whose resolution <= step and whose retention still
        covers ``start``. Falls back to the longest-retention tier."""
        best = None
        for i, spec in enumerate(self.tiers):
            if spec.resolution > step:
                continue
            if self.max_t - spec.retention <= start:
                best = i
        if best is None:
            best = len(self.tiers) - 1
            for i, spec in enumerate(self.tiers):
                if self.max_t - spec.retention <= start:
                    best = i
                    break
        return best

    def stats(self) -> dict:
        points = 0
        for s in self.series.values():
            points += len(s.raw) + sum(len(r.buf) for r in s.rollups)
        return {
            "series": len(self.series),
            "metric_names": len(self.by_name),
            "samples_written": self.samples_written,
            "points_stored": points,
            # array('q') + array('d') -> 16 bytes per stored point
            "approx_bytes": points * 16,
        }
