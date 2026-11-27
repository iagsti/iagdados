from dagster import ScheduleDefinition
from .jobs import orientandospos_job

orientandospos_schedule = ScheduleDefinition(
    name="orientandospos_schedule",
    job=orientandospos_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
