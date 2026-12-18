"""Hourly batch jobs on a scheduler with a fixed number of worker slots.

Each job builds one hourly partition of its own table from its input tables.
A run for hour h is created 10 minutes after the hour closes (a grace period
for stragglers), waits until every input has that hour (a raw table's
watermark has passed the hour's end, or a derived table has built it), then
queues for a worker slot. Failed attempts retry after 5 minutes, at most
twice. A derived table's watermark is the end of the newest hour before which
every partition is built, so a stuck partition holds the table back.
"""

from __future__ import annotations

from dataclasses import dataclass, field

H = 3600
GRACE_S = 600
RETRY_AFTER_S = 300
MAX_ATTEMPTS = 3
SLOTS = 4
DERIVED_FRESHNESS_SLO_S = 2 * H
TRANSIENT_FAIL_P = 0.01

# job (and the table it builds) -> (inputs, typical run minutes, rows per partition)
BATCH_JOBS = {
    "agg.sessions_hourly": (("raw.sessions",), 6, 60),
    "agg.revenue_hourly": (("raw.orders", "raw.payments"), 5, 60),
    "agg.active_users_hourly": (("raw.sessions", "dim.users"), 8, 1),
    "ml.user_features": (("agg.sessions_hourly", "agg.revenue_hourly", "dim.users"), 12, 5000),
    "mart.exec_dashboard": (("agg.revenue_hourly", "agg.active_users_hourly"), 4, 24),
}


@dataclass
class Run:
    job: str
    hour: int
    kind: str = "scheduled"          # scheduled | backfill
    attempt: int = 1
    not_before: int = 0
    queued_at: int | None = None
    started_at: int | None = None
    finishes_at: int | None = None
    order: int = 0


@dataclass
class Scheduler:
    slots: int = SLOTS
    waiting: list = field(default_factory=list)    # runs whose inputs aren't ready yet
    queue: list = field(default_factory=list)      # ready runs waiting for a slot
    running: list = field(default_factory=list)
    backfill_low_priority: bool = False
    _seq: int = 0

    def submit(self, run: Run):
        self._seq += 1
        run.order = self._seq
        self.waiting.append(run)

    def priority(self, run: Run):
        """Fresh hourly runs first, then reprocessing, then a deprioritized backfill."""
        if run.kind == "backfill":
            rank = 2 if self.backfill_low_priority else 0
        else:
            rank = 1 if run.kind == "reprocess" else 0
        return (rank, run.queued_at, run.order)

    def oldest_queued_s(self, now: int, kind: str) -> int:
        ages = [now - r.queued_at for r in self.queue if r.kind == kind]
        return max(ages, default=0)
