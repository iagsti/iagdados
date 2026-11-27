from dagster import ScheduleDefinition
from .jobs import alunosposdoc_job

alunosposdoc_schedule = ScheduleDefinition(
    name="alunosposdoc_schedule",
    job=alunosposdoc_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
