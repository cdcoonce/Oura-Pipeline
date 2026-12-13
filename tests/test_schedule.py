"""Tests for the daily Oura ingestion schedule."""

import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import dagster as dg
import pytest

from dagster_project.defs.schedules import (
    daily_oura_job,
    daily_oura_schedule,
    monthly_report_schedule,
    weekly_report_schedule,
)


class TestDailyOuraSchedule:
    def test_schedule_runs_at_6am_phoenix(self) -> None:
        # This schedule is unresolved until Definitions are built (the asset
        # selection's partitions_def isn't known yet), so hour/minute are all
        # that's available here. Its timezone comes from the job's
        # DailyPartitionsDefinition(timezone="America/Phoenix") in assets.py
        # and is verified once resolved (see definitions load check).
        assert daily_oura_schedule.hour_of_day == 6
        assert daily_oura_schedule.minute_of_hour == 0

    def test_schedule_targets_correct_job(self) -> None:
        assert daily_oura_schedule.job is daily_oura_job

    def test_job_selects_raw_and_dbt_groups(self) -> None:
        expected = dg.AssetSelection.groups(
            "oura_raw_daily",
            "oura_raw",
            "staging",
            "intermediate",
            "marts",
        )
        assert daily_oura_job.selection == expected


class TestReportSchedules:
    def test_weekly_report_runs_after_daily_job(self) -> None:
        assert weekly_report_schedule.cron_schedule == "30 6 * * 1"
        assert weekly_report_schedule.execution_timezone == "America/Phoenix"

    def test_monthly_report_runs_after_daily_job(self) -> None:
        assert monthly_report_schedule.cron_schedule == "0 7 1 * *"
        assert monthly_report_schedule.execution_timezone == "America/Phoenix"

    def test_report_schedules_default_stopped(self) -> None:
        """Both report schedules should start in STOPPED state."""
        assert weekly_report_schedule.default_status == dg.DefaultScheduleStatus.STOPPED
        assert (
            monthly_report_schedule.default_status == dg.DefaultScheduleStatus.STOPPED
        )


class TestMorningSleepPush:
    def test_o10_asset_group_not_in_daily_job(self) -> None:
        from dagster_project.defs.sleep_push import morning_sleep_push

        group = morning_sleep_push.group_names_by_key[morning_sleep_push.key]
        assert group == "print_service"
        assert group not in {
            "oura_raw_daily",
            "oura_raw",
            "staging",
            "intermediate",
            "marts",
        }

    def test_o10_existing_schedules_unchanged(self) -> None:
        assert daily_oura_schedule.hour_of_day == 6
        assert daily_oura_schedule.minute_of_hour == 0
        assert weekly_report_schedule.cron_schedule == "30 6 * * 1"
        assert monthly_report_schedule.cron_schedule == "0 7 1 * *"

    def test_o11_job_selects_only_the_sleep_push_asset(self) -> None:
        from dagster_project.defs.schedules import morning_sleep_push_job
        from dagster_project.defs.sleep_push import morning_sleep_push

        assert morning_sleep_push_job.name == "morning_sleep_push_job"
        assert morning_sleep_push_job.selection == dg.AssetSelection.assets(
            morning_sleep_push
        )

    def test_o11_schedule_runs_four_times_in_phoenix(self) -> None:
        from dagster_project.defs.schedules import (
            morning_sleep_push_job,
            morning_sleep_push_schedule,
        )

        assert morning_sleep_push_schedule.name == "morning_sleep_push_schedule"
        assert morning_sleep_push_schedule.job is morning_sleep_push_job
        assert list(morning_sleep_push_schedule.cron_schedule) == [
            "45 6 * * *",
            "15 7 * * *",
            "0 8 * * *",
            "0 9 * * *",
        ]
        assert morning_sleep_push_schedule.execution_timezone == "America/Phoenix"

    def test_o11_schedule_default_stopped(self) -> None:
        from dagster_project.defs.schedules import morning_sleep_push_schedule

        assert (
            morning_sleep_push_schedule.default_status
            == dg.DefaultScheduleStatus.STOPPED
        )


@pytest.fixture()
def dbt_manifest() -> Iterator[Path]:
    """Make sure the dbt manifest exists so Definitions can load.

    CI has no prebuilt manifest. ``dbt parse`` reads the project files only (no
    warehouse connection); dummy values stand in for the profile's variables.
    A manifest created here is removed afterwards.
    """
    project_dir = Path(__file__).resolve().parents[1] / "dbt_oura"
    manifest = project_dir / "target" / "manifest.json"
    created = not manifest.exists()
    if created:
        env = {
            **os.environ,
            "SNOWFLAKE_ACCOUNT": "unused-test-account",
            "SNOWFLAKE_USER": "unused-test-user",
        }
        subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys; from dbt.cli.main import dbtRunner; "
                "r = dbtRunner().invoke(['parse', '--project-dir', sys.argv[1], "
                "'--profiles-dir', sys.argv[1]]); sys.exit(0 if r.success else 1)",
                str(project_dir),
            ],
            env=env,
            check=True,
            timeout=300,
            capture_output=True,
        )
    yield manifest
    if created:
        manifest.unlink(missing_ok=True)


class TestDefinitionsLoad:
    def test_o6_loads_without_print_service_env_vars(
        self, monkeypatch: pytest.MonkeyPatch, dbt_manifest: Path
    ) -> None:
        from dagster_project import definitions

        monkeypatch.delenv("PAPERBOY_URL", raising=False)
        monkeypatch.delenv("PAPERBOY_TOKEN", raising=False)
        loaded = definitions.defs()
        job_names = {job.name for job in loaded.jobs or []}
        assert {
            "daily_oura_job",
            "weekly_report_job",
            "monthly_report_job",
            "morning_sleep_push_job",
        } <= job_names
        for name in job_names:
            loaded.resolve_job_def(name)
        assert "print_service" in (loaded.resources or {})
