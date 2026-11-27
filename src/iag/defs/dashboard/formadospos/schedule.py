from dagster import ScheduleDefinition
from .jobs import formadospos_job

formadospos_schedule = ScheduleDefinition(
    name="formadospos_schedule",
    job=formadospos_job,
    cron_schedule="0 6 * * 1-5",
    execution_timezone="America/Sao_Paulo",
)
