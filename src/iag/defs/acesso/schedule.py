from dagster import ScheduleDefinition
from .jobs import acesso_job

acesso_schedule = ScheduleDefinition(
    name="acesso_schedule",
    job=acesso_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
