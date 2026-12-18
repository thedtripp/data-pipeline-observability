# Incident: a schema change silently drops 40% of user updates

*Simulated incident. Scenario `incident`, seed 42. Every time, number and alert
below is from that deterministic run, so `python run.py build` reproduces it
exactly. Open the dashboard at
[`#t=54600`](https://thedtripp.github.io/data-pipeline-observability/#t=54600)
(15:10) to follow along.*

## Summary

At 13:00 the producer of `user_updates` shipped a new event schema that
changed a field's type. The `user_sync` stream job couldn't parse 40% of the
events it read and sent them to its dead-letter queue. It kept processing the
rest, so `dim.users` kept advancing its watermark and **looked perfectly fresh
the whole time**, while each hour was missing 40% of its rows.

The dead-letter alert fired in 6 minutes. When the 13:00 hour closed, the
row-count check found `dim.users` at 60% of the producers' audit count, and the
batch layer's quality gate refused to build from it. Two batch jobs failed and
gave up, and the three tables downstream of them went stale. No derived table
was ever built from incomplete data. At 15:30 `user_sync` was redeployed with
the new schema, the dead-letter queue was replayed into `dim.users`, and the
two failed partitions were rebuilt. Everything was fresh again by 15:41.

| | |
|---|---|
| Detection | `DeadLetterRateHigh{job="user_sync"}` (critical) at 13:06; `QualityCheckFailing{table="dim.users"}` at 14:06 |
| Data impact | 70,044 user updates dead-lettered over 2.5 h. `dim.users` ~60% complete from 13:00 until the replay at 15:30. Nothing downstream was built from them |
| Freshness impact | `agg.active_users_hourly`, `ml.user_features` and `mart.exec_dashboard` over their 2 h target from 15:06 to 15:41, peaking at 134% (2 h 40 min old) |
| Unaffected | `agg.sessions_hourly`, `agg.revenue_hourly` and every raw table but `dim.users` |
| Mitigation | 15:30: redeploy `user_sync` with the new schema, replay the dead-letter queue, re-run the 2 failed partitions |
| Time to mitigate | 2 h 30 min from the fault. The fix time is scripted by the scenario: this write-up is about what the signals showed, not about a real team's response |

## Timeline

| Time | Signal | What happened |
|---|---|---|
| 13:00 | event | `user_updates` producer ships the new schema. `user_sync` starts dead-lettering 40% of events with reason `schema_mismatch`. |
| 13:06 | **DeadLetterRateHigh** fires | `user_sync`'s dead-letter ratio is 40.0% (alert at 1% for 5 min). Across all four jobs it is only 0.77%, because `user_updates` is the smallest topic. |
| 13:19 to 13:29 | batch | The 12:00 runs succeed. That hour closed before the change. |
| 14:00 to 14:06 | **QualityCheckFailing** fires | The 13:00 hour closes with 60.0% of its rows. `dim.users` freshness is still 25 seconds. |
| 14:17 | batch | `agg.active_users_hourly` for 13:00, attempt 1: refused by the quality gate (`dim.users` failed its row-count check). |
| 14:27 | batch | `ml.user_features` for 13:00, attempt 1: refused for the same reason. `mart.exec_dashboard` for 13:00 waits for `agg.active_users_hourly`. |
| 14:32, 14:45 | batch | `agg.active_users_hourly` attempts 2 and 3 refused. It gives up on 13:00. |
| 14:46 | **BatchRunFailed** fires | `job=agg.active_users_hourly`. The failed-attempt ratio reaches 75%. |
| 14:46, 15:03 | batch | `ml.user_features` attempts 2 and 3 refused. It gives up on 13:00. |
| 15:04 | **BatchRunFailed** fires | `job=ml.user_features`. |
| 15:06 | **FreshnessSLOBreached** fires | On `agg.active_users_hourly`, `ml.user_features` and `mart.exec_dashboard`: all three still end at 13:00, now over 2 h old. |
| 15:19, 15:27 | batch | The 14:00 runs of both jobs are refused too: that hour is also at 60%. |
| 15:30 | mitigation | `user_sync` redeployed with the new schema. 70,044 dead-lettered events replayed into `dim.users`; its hours are complete again. **QualityCheckFailing** resolves. |
| 15:33 | recovery | **DeadLetterRateHigh** resolves. `agg.active_users_hourly` 14:00, attempt 2, succeeds. |
| 15:36 to 15:43 | recovery | Reprocess runs rebuild the two 13:00 partitions, `mart.exec_dashboard` builds 13:00 and 14:00, and `ml.user_features` builds 14:00. The three **FreshnessSLOBreached** alerts resolve between 15:36 and 15:41. |
| 15:44, 16:02 | recovery | The two **BatchRunFailed** alerts resolve as their 1-hour window drains. |

## Dashboard evidence

![Golden signals at 15:10](screenshots/golden-signals.png)

* **Error ratios.** The dead-lettered line barely leaves the floor: 0.77% of
  all events. The per-job alert is what fired, because 40% of the smallest job
  is invisible in the pipeline-wide ratio. The failed-batch line is at 75%.
* **Data freshness vs SLO.** Worst table 108% at 15:10. Nothing here hints at
  `dim.users`: its own freshness stays at 25 seconds throughout.
* **Breakdowns.** *Dead-lettered events by reason* shows `user_sync
  schema_mismatch` at about 8 events/s from 13:00 to 15:30 against a background of
  near zero. *Row-count checks passing* drops from 4 to 3 at 14:00.
  *Last hour's partition completeness* shows `dim.users` at 60%.

![Topology at 15:10, Completeness mode](screenshots/topology-schema-change.png)

In **Completeness** mode, `dim.users` carries ⊘ **Rows missing** and its
hours from 13:00 on are a lighter blue. The two jobs that read it directly are
✕ **Failing**, and `mart.exec_dashboard` is ⊘ **Stale**: it has built nothing
since 13:00, while the two tables that don't read `dim.users` keep building
every hour. Hovering the 13:00 partition of any table highlights that hour all
the way down the DAG.

## Root cause

The producer changed the type of a field in `user_updates` without
coordinating with its consumers. `user_sync` couldn't parse the events that
used the new type (40% of them) and, as designed, dead-lettered them instead
of crashing.

Dead-lettering kept the job alive, but it also meant the job counted those
events as handled. Its committed offsets advanced, the table's watermark
advanced, and freshness stayed perfect. **Freshness measures how far the data
reaches, not whether it is all there.** Only a second source of truth, the
producers' per-hour audit count, showed that 40% of the rows were missing.

## What went well

* **The per-job dead-letter alert fired in 6 minutes.** A pipeline-wide ratio
  (0.77%) with the same 1% threshold would never have fired.
* **The quality gate held.** No derived table, and so no executive dashboard
  or ML feature, was ever built from a 60%-complete hour. The failure showed
  up as staleness, which is visible and alerted, instead of wrong numbers,
  which are neither.
* **Nothing was lost.** The dead-letter queue kept every rejected event, so
  the fix was a replay and two rebuilt partitions, not a backfill from source.
* **The damage stayed on its branch of the DAG.** Sessions and revenue kept
  building every hour.

## What didn't

* **The batch jobs burned retries on input that was known to be bad.** The
  row-count check was already failing when the first attempt started. Six
  attempts were refused, and `BatchRunFailed` paged twice for a problem that
  was already paging.
* **The row-count check can't fire until an hour closes.** For the first hour
  only the dead-letter alert was evidence of data loss, and it says nothing
  about which tables are affected.
* **Freshness on `dim.users` said everything was fine.** Anyone checking only
  freshness would have trusted the table.

## Follow-ups

| Follow-up | Why |
|---|---|
| Treat a failing quality check on an input as "not ready yet": wait, don't fail | Stops retries being spent on known-bad input, and stops the duplicate `BatchRunFailed` pages. The table still goes stale and still alerts. |
| Check completeness on the open hour too (rows so far vs audit count so far) | Puts the table-level evidence at 13:05 instead of 14:06. |
| Show completeness next to freshness for every table | So a fresh-but-incomplete table looks wrong at a glance. |
| Producer-side schema compatibility check before publishing | Prevents the incident. Not modelled in this simulator. |

## Other faults in the same run (not written up)

* **09:00 to 10:00, hot partition.** 55% of `page_views` on partition 5.
  `ConsumerLagHigh` on `sessionizer` and `FreshnessSLOBreached` on
  `raw.sessions`, then on the four tables built from it once its delayed hours
  aged past 2 h (11:06).
* **17:00 to 18:30, backfill at normal priority.** 168 runs flood the 4 worker
  slots. `SchedulerBacklogged` at 17:36, `FreshnessSLOBreached` on all five
  derived tables at 18:06. Fixed by moving the backfill to low priority.
* **20:00 to 21:30, late mobile uploads.** `LateDataArriving` on `page_views`.
  The outdated partitions are reprocessed without breaching freshness.
* **21:35, cardinality cap.** The backfill and reprocessing push the per-run
  metric past its budget of 200 series, and `CardinalityCapTripped` fires.
