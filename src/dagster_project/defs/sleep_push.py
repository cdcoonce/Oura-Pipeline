"""Morning push of last night's sleep numbers to a home print service.

The pure functions turn Oura records into the small body the receiver
accepts. The asset fetches through the pipeline's own ``oura_api`` resource
and posts through ``print_service``. Nothing is written to Snowflake.
"""

import logging
import math
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import dagster as dg

from .print_service import PrintServiceResource
from .resources import OuraAPI

logger = logging.getLogger(__name__)

DEFAULT_ZONE = "America/Phoenix"


def local_today(now: datetime, zone: str = DEFAULT_ZONE) -> date:
    """Return the calendar date of an aware ``now`` in ``zone``.

    Parameters
    ----------
    now : datetime
        A timezone-aware moment.
    zone : str
        IANA zone name.

    Returns
    -------
    date
        The date in that zone.
    """
    return now.astimezone(ZoneInfo(zone)).date()


def pick_long_sleep(periods: list[dict[str, Any]], day: date) -> dict[str, Any] | None:
    """Pick the longest ``long_sleep`` period belonging to ``day``.

    Parameters
    ----------
    periods : list[dict[str, Any]]
        Sleep-period records.
    day : date
        The day to match against each record's ISO ``day`` string.

    Returns
    -------
    dict[str, Any] | None
        The record with the largest ``total_sleep_duration``, or ``None``.
    """
    candidates = [
        period
        for period in periods
        if period.get("day") == day.isoformat() and period.get("type") == "long_sleep"
    ]
    if not candidates:
        return None
    return max(candidates, key=lambda p: _number(p.get("total_sleep_duration")) or 0)


def record_for_day(records: list[dict[str, Any]], day: date) -> dict[str, Any] | None:
    """Return the record whose ``day`` equals ``day`` (the API may send neighbours)."""
    for record in records:
        if record.get("day") == day.isoformat():
            return record
    return None


def _number(value: Any) -> float | None:
    """Return ``value`` if it is a finite real number, else ``None``.

    Bools, NaN and infinities are not numbers for the receiver.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value):
        return None
    return value


def _in_range(value: Any, low: float, high: float) -> float | None:
    number = _number(value)
    if number is None or not low <= number <= high:
        return None
    return number


def _clock(value: Any) -> str | None:
    """Return ``HH:MM`` as written in an ISO 8601 string's own offset."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return f"{parsed.hour:02d}:{parsed.minute:02d}"


def build_body(
    day: str,
    daily_sleep: dict[str, Any] | None,
    readiness: dict[str, Any] | None,
    period: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Build the receiver's body from the night's records.

    A key whose source is missing, not a number, out of the receiver's range,
    or (for times) unparseable is left out.

    Parameters
    ----------
    day : str
        ISO date string.
    daily_sleep, readiness, period : dict[str, Any] | None
        The daily sleep, daily readiness and long-sleep period records.

    Returns
    -------
    dict[str, Any] | None
        The body, or ``None`` when no key other than ``day`` is left.
    """
    daily_sleep = daily_sleep or {}
    readiness = readiness or {}
    period = period or {}

    body: dict[str, Any] = {}

    sleep_score = _in_range(daily_sleep.get("score"), 0, 100)
    if sleep_score is not None:
        body["sleep_score"] = sleep_score
    readiness_score = _in_range(readiness.get("score"), 0, 100)
    if readiness_score is not None:
        body["readiness_score"] = readiness_score

    seconds = _number(period.get("total_sleep_duration"))
    if seconds is not None:
        minutes = int(seconds // 60)
        if 0 <= minutes <= 1440:
            body["sleep_minutes"] = minutes

    for key, source in (("bed_start", "bedtime_start"), ("bed_end", "bedtime_end")):
        clock = _clock(period.get(source))
        if clock is not None:
            body[key] = clock

    hrv = _in_range(period.get("average_hrv"), 0, 500)
    if hrv is not None:
        body["hrv"] = int(math.floor(hrv + 0.5))  # halves round up
    lowest_hr = _in_range(period.get("lowest_heart_rate"), 0, 250)
    if lowest_hr is not None:
        body["lowest_hr"] = lowest_hr

    if not body:
        return None
    return {"day": day, **body}


@dg.asset(
    group_name="print_service",
    kinds={"api"},
    description="Push last night's sleep numbers to a home print service.",
)
def morning_sleep_push(
    context: dg.AssetExecutionContext,
    oura_api: OuraAPI,
    print_service: PrintServiceResource,
) -> dg.MaterializeResult:
    """Fetch today's sleep records and post them, if the night is recorded.

    Only the pipeline's own ``oura_api`` resource is used. When nothing is
    recorded for today yet, nothing is posted and the run still succeeds.
    Logs and metadata carry key names and counts only, never values.
    """
    today = local_today(datetime.now().astimezone())
    daily_sleep = record_for_day(
        list(oura_api.fetch_daily("sleep", today, today)), today
    )
    readiness = record_for_day(
        list(oura_api.fetch_daily("readiness", today, today)), today
    )
    period = pick_long_sleep(oura_api.fetch_sleep_periods(today, today), today)

    body = build_body(today.isoformat(), daily_sleep, readiness, period)
    if body is None:
        context.log.info("No sleep record for today yet; nothing sent")
        return dg.MaterializeResult(metadata={"pushed": False})

    print_service.post_sleep(body)
    keys = sorted(body)
    context.log.info("Sent %d fields to the print service", len(keys))
    return dg.MaterializeResult(metadata={"pushed": True, "keys": keys})
