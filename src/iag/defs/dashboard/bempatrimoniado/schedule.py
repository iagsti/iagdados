from dagster import ScheduleDefinition
from .jobs import bempatrimoniado_job

bempatrimoniado_schedule = ScheduleDefinition(
    name="bempatrimoniado_schedule",
    job=bempatrimoniado_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
