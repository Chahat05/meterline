"""Airflow DAG for meterline: one task per pipeline step, daily at 02:30 UTC (after the 02:00 close).

Written against the Airflow 2.x TaskFlow API. It has NOT been run on a real Airflow deployment; the tests only
check that it imports without Airflow and that its task order matches meterline.pipeline.STEPS. To keep every
task idempotent and retryable on its own, each task recomputes from the landed files up to its step (cheap at
demo size). A production version would persist the tables between tasks instead.
"""
from __future__ import annotations

from datetime import datetime

from meterline import pipeline

WORLD = "/data/meterline/world"     # where the consumer lands events, broker state and counter scrapes
REPORT = "/data/meterline/report-{ds}.txt"

TASK_ORDER = pipeline.STEPS + ["report"]

try:
    from airflow.decorators import dag, task
except ImportError:  # lets tests and local runs import this file without Airflow installed
    dag = task = None


def _step(name: str, ds: str) -> None:
    run = pipeline.Run(WORLD)
    upto = pipeline.STEPS if name == "report" else pipeline.STEPS[: pipeline.STEPS.index(name) + 1]
    for s in upto:
        getattr(run, s)()
    if name == "report":
        from meterline.cli import report
        with open(REPORT.format(ds=ds), "w") as fh:
            fh.write(report(run))


if dag is not None:
    @dag(schedule="30 2 * * *", start_date=datetime(2026, 12, 1), catchup=False, max_active_runs=1,
         tags=["metering", "data-quality"])
    def meterline_daily():
        prev = None
        for name in TASK_ORDER:
            t = task(task_id=name, retries=2)(_step)(name, "{{ ds }}")
            if prev is not None:
                prev >> t
            prev = t

    meterline_daily()
