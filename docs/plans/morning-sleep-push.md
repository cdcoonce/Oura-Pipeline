# Morning sleep push

Goal: each morning, push last night's sleep numbers to a home print service,
reusing the pipeline's own Oura client. Nothing is written to Snowflake.

## Pieces

1. `defs/sleep_push.py`: pure functions (`local_today`, `pick_long_sleep`,
   `build_body`, `record_for_day`) plus the asset `morning_sleep_push`
   (group `print_service`, no upstream deps, not partitioned).
2. `defs/print_service.py`: `PrintServiceResource` (`url`, `token`) with
   `post_sleep(body)`; built from two env vars in `definitions.py`.
3. `defs/schedules.py`: `morning_sleep_push_job` (that asset only) and
   `morning_sleep_push_schedule` (06:45, 07:15, 08:00, 09:00 America/Phoenix,
   default STOPPED, switched on in the UI on the server).
4. README section and `.env.example` variable names.

## Rules

- The asset fetches only through the existing `oura_api` resource:
  `fetch_daily("sleep" | "readiness", today, today)` and
  `fetch_sleep_periods(today, today)` (the method applies the exclusive
  end-date rule itself).
- No body (night not recorded yet): no POST, run succeeds, `pushed: False`.
- Body present: one POST; metadata lists key names only. A failed POST fails
  the run.
- No log line, metadata value or exception text carries a health number or a
  time of day, and none carries the token.
- The asset stays out of `daily_oura_job` (its group is not selected there).

## Tests (written first)

`tests/test_sleep_push.py`, `tests/test_print_service.py` (local stub server),
additions to `tests/test_schedule.py`. No Snowflake, Oura or network access.
