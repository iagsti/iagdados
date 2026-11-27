from dagster import ScheduleDefinition
from .jobs import habilitacaograd_job

habilitacaograd_schedule = ScheduleDefinition(
    name="habilitacaograd_schedule",
    job=habilitacaograd_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
