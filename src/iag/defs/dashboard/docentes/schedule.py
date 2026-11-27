from dagster import ScheduleDefinition
from .jobs import docentes_job

docentes_schedule = ScheduleDefinition(
    name="docentes_schedule",
    job=docentes_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
