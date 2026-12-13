import dagster as dg

from .report_assets import monthly_health_report, weekly_health_report
from .sleep_push import morning_sleep_push

daily_oura_job = dg.define_asset_job(
    name="daily_oura_job",
    selection=dg.AssetSelection.groups(
        "oura_raw_daily",
        "oura_raw",
        "staging",
        "intermediate",
        "marts",
    ),
)

daily_oura_schedule = dg.build_schedule_from_partitioned_job(
    job=daily_oura_job,
    hour_of_day=6,
    minute_of_hour=0,
    # execution_timezone is inherited from the job's DailyPartitionsDefinition
    # (America/Phoenix, set in assets.py) — build_schedule_from_partitioned_job
    # rejects an explicit cron_schedule/execution_timezone for a time-partitioned
    # job, since it derives the cron schedule from the partitions definition.
)

weekly_report_job = dg.define_asset_job(
    name="weekly_report_job",
    selection=dg.AssetSelection.assets(weekly_health_report),
)

monthly_report_job = dg.define_asset_job(
    name="monthly_report_job",
    selection=dg.AssetSelection.assets(monthly_health_report),
)

weekly_report_schedule = dg.ScheduleDefinition(
    job=weekly_report_job,
    cron_schedule="30 6 * * 1",  # Monday 6:30 AM Phoenix (after daily job)
    execution_timezone="America/Phoenix",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

monthly_report_schedule = dg.ScheduleDefinition(
    job=monthly_report_job,
    cron_schedule="0 7 1 * *",  # 1st of month 7:00 AM Phoenix (after daily job)
    execution_timezone="America/Phoenix",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)

morning_sleep_push_job = dg.define_asset_job(
    name="morning_sleep_push_job",
    selection=dg.AssetSelection.assets(morning_sleep_push),
)

# Four tries each morning: the night's record may land late. Each run sends
# nothing until the record exists. Switched on in the UI on the server.
morning_sleep_push_schedule = dg.ScheduleDefinition(
    name="morning_sleep_push_schedule",
    job=morning_sleep_push_job,
    cron_schedule=[
        "45 6 * * *",  # 06:45 Phoenix
        "15 7 * * *",  # 07:15 Phoenix
        "0 8 * * *",  # 08:00 Phoenix
        "0 9 * * *",  # 09:00 Phoenix
    ],
    execution_timezone="America/Phoenix",
    default_status=dg.DefaultScheduleStatus.STOPPED,
)
