"""Load profiles and fault scenarios. Times are seconds from 00:00.

Every scenario except ``normal`` exists to trip a specific alert; the tests
check that it does, and that ``normal`` trips none.
"""

from factory_core.adapter import Fault, Scenario

H, M = 3600, 60

# Consumer-app traffic: quiet overnight, peak in the evening.
DIURNAL = [(0, 0.55), (4 * H, 0.45), (8 * H, 0.8), (12 * H, 0.95), (17 * H, 1.0),
           (20 * H, 1.15), (23 * H, 0.8), (24 * H, 0.55)]


def _window(day, start_h, hours):
    """Slice the diurnal curve: a shorter scenario starting at start_h."""
    start = start_h * H
    pts = [(0, _at(day, start))]
    pts += [(t - start, m) for t, m in day if start < t < start + hours * H]
    pts.append((hours * H, _at(day, start + hours * H)))
    return pts


def _at(pts, t):
    for (t0, m0), (t1, m1) in zip(pts, pts[1:]):
        if t0 <= t <= t1:
            return m0 + (m1 - m0) * (t - t0) / (t1 - t0)
    return pts[-1][1]


def _bump(base, start, end, factor, ramp=5 * M):
    """Multiply a load curve by `factor` between start and end."""
    out = []
    for t in sorted({t for t, _ in base} | {start, start + ramp, end - ramp, end}):
        m = _at(base, t)
        if start + ramp <= t <= end - ramp:
            m *= factor
        elif start < t < start + ramp:
            m *= 1 + (factor - 1) * (t - start) / ramp
        elif end - ramp < t < end:
            m *= 1 + (factor - 1) * (end - t) / ramp
        out.append((t, m))
    return out


def scenarios() -> dict:
    evening = _window(DIURNAL, 16, 6)   # 6 h scenarios run 16:00-22:00 traffic
    return {
        "normal": Scenario("normal", "24 h of ordinary daily traffic. No faults. Baseline: no alert may fire.",
                           24 * H, DIURNAL),
        "traffic_spike": Scenario(
            "traffic_spike", "6 h of evening traffic with a 2.2x spike for an hour (a product launch).",
            6 * H, _bump(evening, 2 * H, 3 * H, 2.2)),
        "hot_partition": Scenario(
            "hot_partition", "6 h: a hot key sends 45% of page_views to one partition for an hour. "
                             "raw.sessions falls behind, and every table built from it goes stale too.",
            6 * H, evening,
            [Fault("hot_partition", 1 * H, 2 * H, {"topic": "page_views", "partition": 5, "share": 0.45})]),
        "bad_deploy": Scenario(
            "bad_deploy", "6 h: an order_enricher deploy runs at 35% speed until rolled back 75 min later.",
            6 * H, evening,
            [Fault("bad_deploy", 2 * H, 3 * H + 15 * M, {"job": "order_enricher", "speed": 0.35})]),
        "backfill": Scenario(
            "backfill", "6 h: a 7-day backfill of ml.user_features is launched at normal priority at 02:00 "
                        "and floods the batch scheduler until on-call moves it to low priority at 03:30.",
            6 * H, evening,
            [Fault("backfill", 2 * H, 3 * H + 30 * M, {"job": "ml.user_features", "hours": 168})]),
    }
