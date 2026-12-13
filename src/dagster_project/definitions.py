import dagster as dg
from dagster_dbt import DbtCliResource

from .defs import (
    assets,
    checks,
    dbt_assets,
    report_assets,
    schedules,
    sleep_push,
)
from .defs.print_service import PrintServiceResource
from .defs.resources import OuraAPI, SnowflakeResource
from .reports.report_delivery import SESDeliveryResource


@dg.definitions
def defs():
    snowflake_resource = SnowflakeResource(
        account=dg.EnvVar("SNOWFLAKE_ACCOUNT"),
        user=dg.EnvVar("SNOWFLAKE_USER"),
        private_key=dg.EnvVar("SNOWFLAKE_PRIVATE_KEY"),
        warehouse=dg.EnvVar("SNOWFLAKE_WAREHOUSE"),
        database=dg.EnvVar("SNOWFLAKE_DATABASE"),
        role=dg.EnvVar("SNOWFLAKE_ROLE"),
    )
    return dg.load_definitions_from_modules(
        modules=[assets, checks, dbt_assets, report_assets, schedules, sleep_push],
        resources={
            "snowflake": snowflake_resource,
            "oura_api": OuraAPI(
                client_id=dg.EnvVar("OURA_CLIENT_ID"),
                client_secret=dg.EnvVar("OURA_CLIENT_SECRET"),
                snowflake=snowflake_resource,
            ),
            "dbt": DbtCliResource(
                project_dir=dbt_assets.DBT_PROJECT_DIR,
                profiles_dir=dbt_assets.DBT_PROFILES_DIR,
                target="dev",
            ),
            "print_service": PrintServiceResource(
                url=dg.EnvVar("PAPERBOY_URL"),
                token=dg.EnvVar("PAPERBOY_TOKEN"),
            ),
            "ses": SESDeliveryResource(
                sender_email=dg.EnvVar("SES_SENDER_EMAIL"),
                recipient_email=dg.EnvVar("SES_RECIPIENT_EMAIL"),
                aws_region=dg.EnvVar("AWS_REGION"),
            ),
        },
        executor=dg.in_process_executor,
    )
