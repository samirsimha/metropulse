# metropulse

## Goal
Measure how accurate Madison Metro's own bus arrival predictions are, and try to beat them.
This is a portfolio project for infra, backend and ML-infra roles. It should show three things:
a real long-running service, data-quality work, and a result that beats Metro.

## How to work with me
- I write the code. You explain, review and give hints. Don't generate files or hand me fixes.
- When something breaks, coach me toward the bug instead of debugging it for me.
- Keep it short. When logic is confusing, use small worked examples.
- Read-only diagnostic scripts against my data are fine when I ask for them.

## Architecture
- **Repo:** github.com/samirsimha/metropulse (Python, venv).
- **Collector:** polls Metro's 3 GTFS-Realtime feeds (trip updates, vehicle positions,
  alerts) every 30s. It saves raw `.pb` files keyed by `header.timestamp`, so duplicate
  fetches just overwrite. It runs as a systemd service on a GCP e2-micro (~1GB RAM,
  30GB disk) and has collected continuously since 2026-10-05.
  It's a plain `while True` + `sleep(30)` loop with no backoff. A failed fetch is retried on the next cycle.
- **Parser:** `processing/parsing.py`
  1. Loads static GTFS `stop_times.txt` (~600k rows) into a dict:
     `(trip_id, stop_sequence) -> scheduled arrival`.
  2. Parses each trip-update snapshot and keeps only `schedule_relationship == SCHEDULED`.
  3. Matches on `(trip_id, stop_sequence)` and also requires the same `stop_id`.
  4. Prediction time is `arrival.time`, falling back to `departure.time`.
  5. Service-day resolution: tries yesterday, today and tomorrow midnight and keeps
     whichever puts scheduled closest to predicted. GTFS times can exceed 24:00.
  6. Outputs one Parquet file per service date (`delays_YYYY-MM-DD.parquet`) with a
     `service_date` column. Corrupt or empty `.pb` files are skipped via try/except.

## Key decisions (and why)
- **Key is (trip_id, stop_sequence), not (trip_id, stop_id):** 1,659 of 14,199 trips are
  loops that visit the same stop twice.
- **stop_id must also match:** detours renumber stop_sequence. Shifted stops get skipped for now.
- **Parquet over CSV:** 23MB vs 210MB for 3.48M rows.
- **Fresh `FeedMessage` per parse:** reusing one object leaked memory and the collector got
  OOM-killed every ~8h. Fixed, and memory has been flat at ~31–50MB for weeks.
- **Service day is inferred, not read from the feed:** GTFS-RT `trip.start_date` would give
  the agency's own service date, but Metro leaves it empty. A sample of 23 snapshots / 3,832 trip
  updates from Oct 2–5 (checked 2026-11-28) had 0 filled in. So the parser keeps the
  closest-midnight heuristic. If Metro ever starts filling it in: use it, with the heuristic as fallback.
- **No queues, Redis or k8s.** One feed at 30s doesn't need them, and adding them would be padding.

## Phases / status (~35–40% done as of 2026-11-28)
1. Collection: DONE
2. Parser: ~90% done. **Next up: A4, skip service dates that already have a Parquet file**
   (partway through it).
3. Full run + ground truth: NOT STARTED. Parse everything since Oct 5 (~50 days,
   ~50–60M rows, ~400MB). "Actual" arrival = last prediction before the bus passed,
   cross-checked with vehicle positions.
4. Score Metro: error by lead time, route and time of day
5. Beat Metro: my own model vs theirs
6. Ship: README, write-up, devlog entries

## Urgent constraint: VM disk
- **Disk is ~3.5 weeks from full as of 2026-11-26** (trips use 14 of 15G).
  Plan: finish A4, run the parser on the VM, keep the Parquet, move raw `.pb` to GCS,
  then delete the local copies.
- **Running the parser on the VM is risky:** with ~1GB RAM, the OOM killer may kill the
  *collector* instead of the parser. Hold one day at a time in memory, use `nice -n 19`,
  test on one day while watching `top`. Fallback: parse on the Mac and push the Parquet up.

## Known data quirks / open issues
- **Layovers:** stops 1679 and 1748 have arrival != departure (15–18 min gap, 298 rows).
  If the feed only sends a departure there, the delay is off by up to ~18 min.
  Later: store both scheduled times plus an `is_departure` flag.
- **Detours:** stops after an inserted stop get skipped. Later: re-match on stop_id within the trip.
- **Minute rounding:** 77% of predictions are whole minutes and ~26% of delays are exactly 0
  (schedule echoes). Filter by lead-time window and vehicle assignment before analysis.
  Treat sub-minute delays as noise.
- **No actual vs predicted flag in the feed.** This is the core problem of phase 3.
- Metro publishes every ~30–60s, so gaps between files are normal. One real outage on
  2026-11-20 (5 min, Metro's side).
- Local Mac data (575 snapshots, Oct 2–5) has big gaps from before the leak fix. Use it
  for parser testing only, not analysis.

## Open questions
- How do I define the moment a bus "passed" a stop for ground truth? Prediction goes stale?
  Stop drops out of the feed? Vehicle position?
- What model and baseline for phase 5?
- Prometheus metrics on the collector (fetch success/errors, feed staleness, disk)?
  Probably the best ops add-on.
- Add backoff on fetch errors?

## Devlog queue
Written up: OOM leak. To write: disk resize, ±24h service-day bug (+ Metro omits `start_date`, so the
service day must be inferred), detour handling, 2026-11-26 health-check findings,
A4 incremental parsing (late-night trips span two snapshot days; once a Parquet file is written
it's final, so only fully finished days may be written).
