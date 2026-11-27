from dagster import ScheduleDefinition
from .jobs import egressos_job

egressos_schedule = ScheduleDefinition(
    name="egressos_schedule",
    job=egressos_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
