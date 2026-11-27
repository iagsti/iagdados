from dagster import ScheduleDefinition
from .jobs import docentespos_job

docentespos_schedule = ScheduleDefinition(
    name="docentespos_schedule",
    job=docentespos_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
