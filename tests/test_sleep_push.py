"""Tests for the morning sleep push: pure functions, asset and wiring."""

import inspect
import logging
from datetime import date, datetime, timezone, timedelta
from typing import Any

import dagster as dg
import pytest

from dagster_project.defs.resources import OuraAPI
from dagster_project.defs.sleep_push import (
    build_body,
    local_today,
    morning_sleep_push,
    pick_long_sleep,
    record_for_day,
)

DAY = date(2031, 3, 14)
DAY_ISO = "2031-03-14"


def _period(**overrides: Any) -> dict[str, Any]:
    record: dict[str, Any] = {
        "day": DAY_ISO,
        "type": "long_sleep",
        "total_sleep_duration": 25_260,  # 421 minutes
        "bedtime_start": "2031-03-13T23:12:30-07:00",
        "bedtime_end": "2031-03-14T06:41:00-07:00",
        "average_hrv": 51.6,
        "lowest_heart_rate": 49,
    }
    record.update(overrides)
    return record


# --------------------------------------------------------------------- O1
def test_o1_local_today_uses_phoenix_date_not_utc_date() -> None:
    # 03:30 UTC on the 14th is still the evening of the 13th in Phoenix (UTC-7).
    now = datetime(2031, 3, 14, 3, 30, tzinfo=timezone.utc)
    assert local_today(now) == date(2031, 3, 13)


def test_o1_local_today_after_phoenix_midnight() -> None:
    now = datetime(2031, 3, 14, 7, 5, tzinfo=timezone.utc)
    assert local_today(now) == DAY


def test_o1_local_today_accepts_other_zone_and_offsets() -> None:
    now = datetime(2031, 3, 14, 23, 30, tzinfo=timezone(timedelta(hours=-7)))
    assert local_today(now, "UTC") == date(2031, 3, 15)


# --------------------------------------------------------------------- O2
def test_o2_pick_long_sleep_takes_largest_duration() -> None:
    small = _period(total_sleep_duration=1_000)
    big = _period(total_sleep_duration=30_000)
    assert pick_long_sleep([small, big], DAY) is big


def test_o2_pick_long_sleep_ignores_other_days_and_types() -> None:
    nap = _period(type="late_nap", total_sleep_duration=99_000)
    other_day = _period(day="2031-03-13", total_sleep_duration=99_000)
    mine = _period(total_sleep_duration=500)
    assert pick_long_sleep([nap, other_day, mine], DAY) is mine


def test_o2_pick_long_sleep_none_when_nothing_matches() -> None:
    assert pick_long_sleep([], DAY) is None
    assert pick_long_sleep([_period(type="late_nap")], DAY) is None
    assert pick_long_sleep([_period(day="2031-03-15")], DAY) is None


# --------------------------------------------------------------------- O3
def test_o3_build_body_full() -> None:
    body = build_body(DAY_ISO, {"score": 83}, {"score": 77}, _period())
    assert body == {
        "day": DAY_ISO,
        "sleep_score": 83,
        "readiness_score": 77,
        "sleep_minutes": 421,
        "bed_start": "23:12",
        "bed_end": "06:41",
        "hrv": 52,
        "lowest_hr": 49,
    }


def test_o3_sleep_minutes_floor_divides() -> None:
    body = build_body(DAY_ISO, None, None, _period(total_sleep_duration=25_319))
    assert body is not None and body["sleep_minutes"] == 421


def test_o3_times_keep_their_own_offset_without_conversion() -> None:
    period = _period(
        bedtime_start="2031-03-13T22:05:00+02:00",
        bedtime_end="2031-03-14T05:59:59+02:00",
    )
    body = build_body(DAY_ISO, None, None, period)
    assert body is not None
    assert body["bed_start"] == "22:05"
    assert body["bed_end"] == "05:59"


def test_o3_hrv_rounds_to_nearest_integer() -> None:
    low = build_body(DAY_ISO, None, None, _period(average_hrv=40.4))
    high = build_body(DAY_ISO, None, None, _period(average_hrv=40.6))
    assert low is not None and low["hrv"] == 40
    assert high is not None and high["hrv"] == 41


def test_o3_hrv_half_rounds_up() -> None:
    body = build_body(DAY_ISO, None, None, _period(average_hrv=44.5))
    assert body is not None and body["hrv"] == 45
    body = build_body(DAY_ISO, None, None, _period(average_hrv=45.5))
    assert body is not None and body["hrv"] == 46


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), float("-inf")])
def test_o3_nan_and_infinity_are_left_out(bad: float) -> None:
    body = build_body(
        DAY_ISO,
        {"score": bad},
        {"score": bad},
        _period(total_sleep_duration=bad, average_hrv=bad, lowest_heart_rate=bad),
    )
    assert body is not None
    for key in ("sleep_score", "readiness_score", "sleep_minutes", "hrv", "lowest_hr"):
        assert key not in body
    assert body["bed_start"] == "23:12"


def test_o3_missing_sources_are_left_out() -> None:
    body = build_body(DAY_ISO, {"score": 70}, None, None)
    assert body == {"day": DAY_ISO, "sleep_score": 70}


@pytest.mark.parametrize("bad", [None, "80", True, False, [1], {}])
def test_o3_non_numbers_are_left_out(bad: Any) -> None:
    body = build_body(
        DAY_ISO, {"score": bad}, {"score": 60}, _period(lowest_heart_rate=bad)
    )
    assert body is not None
    assert "sleep_score" not in body
    assert "lowest_hr" not in body
    assert body["readiness_score"] == 60


@pytest.mark.parametrize(
    "key, source, value, present",
    [
        ("sleep_score", "daily", 0, True),
        ("sleep_score", "daily", 100, True),
        ("sleep_score", "daily", 101, False),
        ("sleep_score", "daily", -1, False),
        ("readiness_score", "readiness", 100, True),
        ("readiness_score", "readiness", 101, False),
        ("readiness_score", "readiness", -1, False),
        ("sleep_minutes", "period", 1440 * 60, True),
        ("sleep_minutes", "period", 1441 * 60, False),
        ("sleep_minutes", "period", -60, False),
        ("hrv", "period", 500, True),
        ("hrv", "period", 501, False),
        ("hrv", "period", -1, False),
        ("lowest_hr", "period", 250, True),
        ("lowest_hr", "period", 251, False),
        ("lowest_hr", "period", -1, False),
    ],
)
def test_o3_range_limits(key: str, source: str, value: Any, present: bool) -> None:
    daily: dict[str, Any] = {"score": 50}
    readiness: dict[str, Any] = {"score": 50}
    period = _period()
    if source == "daily":
        daily = {"score": value}
    elif source == "readiness":
        readiness = {"score": value}
    else:
        field = {
            "sleep_minutes": "total_sleep_duration",
            "hrv": "average_hrv",
            "lowest_hr": "lowest_heart_rate",
        }[key]
        period[field] = value
    body = build_body(DAY_ISO, daily, readiness, period)
    assert body is not None
    assert (key in body) is present


def test_o3_unparseable_time_is_left_out() -> None:
    period = _period(bedtime_start="not a time", bedtime_end=None)
    body = build_body(DAY_ISO, None, None, period)
    assert body is not None
    assert "bed_start" not in body
    assert "bed_end" not in body
    assert "sleep_minutes" in body


def test_o3_returns_none_when_only_day_is_left() -> None:
    assert build_body(DAY_ISO, None, None, None) is None
    assert build_body(DAY_ISO, {}, {"score": None}, {}) is None
    assert build_body(DAY_ISO, {"score": 900}, None, None) is None


# --------------------------------------------------------------------- O4
def test_o4_record_for_day_picks_matching_day() -> None:
    neighbours = [{"day": "2031-03-13", "score": 1}, {"day": DAY_ISO, "score": 2}]
    assert record_for_day(neighbours, DAY) == {"day": DAY_ISO, "score": 2}


def test_o4_record_for_day_none_when_absent() -> None:
    assert record_for_day([{"day": "2031-03-15"}], DAY) is None
    assert record_for_day([], DAY) is None


# ------------------------------------------------------- fakes for the asset
class FakeOuraAPI:
    """Stands in for ``OuraAPI``; records the calls the asset makes."""

    def __init__(
        self,
        daily: dict[str, list[dict[str, Any]]],
        periods: list[dict[str, Any]],
    ) -> None:
        self._daily = daily
        self._periods = periods
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def fetch_daily(self, kind: str, start: date, end: date) -> list[dict[str, Any]]:
        self.calls.append(("fetch_daily", (kind, start, end)))
        return self._daily.get(kind, [])

    def fetch_sleep_periods(self, start: date, end: date) -> list[dict[str, Any]]:
        self.calls.append(("fetch_sleep_periods", (start, end)))
        return self._periods


class FakePrintService:
    """Stands in for ``PrintServiceResource``."""

    def __init__(self, error: Exception | None = None) -> None:
        self.bodies: list[dict[str, Any]] = []
        self._error = error

    def post_sleep(self, body: dict[str, Any]) -> int:
        self.bodies.append(body)
        if self._error is not None:
            raise self._error
        return 201


@pytest.fixture()
def frozen_today(monkeypatch: pytest.MonkeyPatch) -> date:
    monkeypatch.setattr(
        "dagster_project.defs.sleep_push.local_today", lambda *a, **k: DAY
    )
    return DAY


def _run(oura: Any, printer: Any) -> dg.MaterializeResult:
    return dg.materialize(
        [morning_sleep_push],
        resources={"oura_api": oura, "print_service": printer},
        raise_on_error=False,
    )


def _full_oura() -> FakeOuraAPI:
    return FakeOuraAPI(
        {
            "sleep": [
                {"day": "2031-03-13", "score": 10},
                {"day": DAY_ISO, "score": 83},
            ],
            "readiness": [{"day": DAY_ISO, "score": 77}],
        },
        [_period(total_sleep_duration=500), _period()],
    )


# --------------------------------------------------------------------- O7
def test_o7_asset_shape() -> None:
    key = morning_sleep_push.key
    assert morning_sleep_push.partitions_def is None
    assert morning_sleep_push.group_names_by_key[key] == "print_service"
    assert not morning_sleep_push.asset_deps[key]


def test_o7_asset_fetches_only_through_oura_api_for_today(frozen_today: date) -> None:
    oura = _full_oura()
    printer = FakePrintService()
    result = _run(oura, printer)
    assert result.success
    assert oura.calls == [
        ("fetch_daily", ("sleep", DAY, DAY)),
        ("fetch_daily", ("readiness", DAY, DAY)),
        ("fetch_sleep_periods", (DAY, DAY)),
    ]
    assert printer.bodies == [
        {
            "day": DAY_ISO,
            "sleep_score": 83,
            "readiness_score": 77,
            "sleep_minutes": 421,
            "bed_start": "23:12",
            "bed_end": "06:41",
            "hrv": 52,
            "lowest_hr": 49,
        }
    ]


def test_o7_fakes_match_the_real_signatures() -> None:
    for method in ("fetch_daily", "fetch_sleep_periods"):
        real = inspect.signature(getattr(OuraAPI, method))
        fake = inspect.signature(getattr(FakeOuraAPI, method))
        assert list(real.parameters) == list(fake.parameters), method
        for name, param in real.parameters.items():
            assert fake.parameters[name].kind == param.kind, (method, name)
    from dagster_project.defs.print_service import PrintServiceResource

    assert list(inspect.signature(PrintServiceResource.post_sleep).parameters) == list(
        inspect.signature(FakePrintService.post_sleep).parameters
    )


# --------------------------------------------------------------------- O8
def test_o8_nothing_for_today_means_no_post_and_success(frozen_today: date) -> None:
    oura = FakeOuraAPI({"sleep": [{"day": "2031-03-13", "score": 5}]}, [])
    printer = FakePrintService()
    result = _run(oura, printer)
    assert result.success
    assert printer.bodies == []
    event = result.get_asset_materialization_events()[0]
    metadata = event.materialization.metadata
    assert metadata["pushed"].value is False


# --------------------------------------------------------------------- O9
def test_o9_pushed_metadata_lists_key_names_only(frozen_today: date) -> None:
    printer = FakePrintService()
    result = _run(_full_oura(), printer)
    metadata = result.get_asset_materialization_events()[0].materialization.metadata
    assert metadata["pushed"].value is True
    keys = metadata["keys"].value
    assert sorted(keys) == sorted(printer.bodies[0])
    rendered = repr({k: v.value for k, v in metadata.items()})
    for secret in ("83", "421", "23:12", "06:41", "52"):
        assert f"'{secret}'" not in rendered
    assert "421" not in rendered and "23:12" not in rendered


def test_o9_failed_post_fails_the_run(frozen_today: date) -> None:
    printer = FakePrintService(error=RuntimeError("print service returned HTTP 500"))
    result = _run(_full_oura(), printer)
    assert not result.success
    assert len(printer.bodies) == 1


# -------------------------------------------------------------------- O12
def _written_text(
    instance: dg.DagsterInstance, result: dg.ExecuteInProcessResult
) -> str:
    """Log messages, metadata values and error text the run produced.

    Run ids, event ids and other generated ids are not scanned: random hex in
    them can contain a short digit run by chance.
    """
    parts: list[str] = []
    for entry in instance.all_logs(result.run_id):
        parts.append(entry.user_message)
        event = entry.dagster_event
        if event is None:
            continue
        parts.append(str(event.message))
        data = event.event_specific_data
        error = getattr(data, "error", None)
        while error is not None:  # the failing exception sits on a cause chain
            parts.append(str(error.message))
            parts.extend(str(line) for line in error.stack)
            error = error.cause
        materialization = getattr(data, "materialization", None)
        if materialization is not None:
            for key, value in materialization.metadata.items():
                parts.append(key)
                parts.append(str(value.value))
    return "\n".join(parts)


# Distinctive in-range values that random ids cannot reproduce by chance.
_O12_PERIOD = {
    "total_sleep_duration": 61_020,  # 1017 minutes
    "bedtime_start": "2031-03-13T23:17:30-07:00",
    "bedtime_end": "2031-03-14T06:49:00-07:00",
    "average_hrv": 51.63,
}
FORBIDDEN = ("1017", "61020", "23:17", "06:49", "51.63", "2031-03-13T23")


def _o12_oura() -> FakeOuraAPI:
    oura = _full_oura()
    oura._periods = [_period(**_O12_PERIOD)]
    return oura


def test_o12_logs_and_metadata_hold_no_health_numbers_or_times(
    frozen_today: date, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [morning_sleep_push],
        resources={"oura_api": _o12_oura(), "print_service": FakePrintService()},
        instance=instance,
    )
    text = _written_text(instance, result) + "\n" + caplog.text
    assert "pushed" in text  # the capture really contains the run's records
    for forbidden in FORBIDDEN:
        assert forbidden not in text.replace(DAY_ISO, ""), forbidden


def test_o12_failure_text_holds_no_health_numbers(frozen_today: date) -> None:
    instance = dg.DagsterInstance.ephemeral()
    result = dg.materialize(
        [morning_sleep_push],
        resources={
            "oura_api": _o12_oura(),
            "print_service": FakePrintService(
                error=RuntimeError("Print service returned HTTP 500")
            ),
        },
        instance=instance,
        raise_on_error=False,
    )
    assert not result.success
    text = _written_text(instance, result)
    assert "HTTP 500" in text
    for forbidden in FORBIDDEN:
        assert forbidden not in text.replace(DAY_ISO, ""), forbidden
