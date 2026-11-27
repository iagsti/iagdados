from dagster import ScheduleDefinition
from .jobs import historicograd_job

historicograd_schedule = ScheduleDefinition(
    name="historicograd_schedule",
    job=historicograd_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
