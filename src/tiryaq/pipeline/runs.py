"""The run log. All other pipeline state is derived from it."""
from datetime import UTC, datetime

from pyspark.sql import functions as F


def started(lake):
    return lake.read("control.runs").where("status = 'STARTED'")


def finished(lake):
    return lake.read("control.runs").where("status = 'DONE'")


def processed_batches(lake):
    return started(lake).select(F.explode("batches").alias("batch_id")).distinct()


def active_decisions(lake):
    """A decision counts only once its run has STARTED. That single append is the commit point."""
    return lake.read("control.decisions").join(started(lake).select("run_id").distinct(), "run_id", "left_semi")


def log(lake, lease, run_id, kind, status, batches=(), incident_id=None):
    row = (run_id, kind, status, lease.epoch, list(batches), incident_id, datetime.now(UTC))
    lease.append("control.runs", lake.frame("control.runs", [row]))
