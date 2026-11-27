from dagster import ScheduleDefinition
from .jobs import ingressosgrad_job

ingressosgrad_schedule = ScheduleDefinition(
    name="ingressosgrad_schedule",
    job=ingressosgrad_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
