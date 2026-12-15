"""Incidents and their append-only history. The state of an incident is its latest event."""
from datetime import UTC, datetime

from pyspark.sql import functions as F

CLOSED = ("HEALED", "PROVEN", "DISMISSED")


class NotReady(RuntimeError):
    """The step is valid but something it needs has not happened yet."""


def event(lake, incident_id, name, actor="system", plan_hash=None, note=None):
    lake.rows("control.incident_events", [(incident_id, name, actor, plan_hash, note, datetime.now(UTC))])


def listing(lake):
    ev = lake.read("control.incident_events").groupBy("incident_id").agg(
        F.max_by("event", "at").alias("state"), F.min("at").alias("opened_at"))
    return lake.read("control.incidents").join(ev, "incident_id").orderBy("opened_at", "incident_id")


def get(lake, incident_id):
    r = listing(lake).where(F.col("incident_id") == incident_id).first()
    if not r:
        raise KeyError(f"unknown incident {incident_id}")
    return r


def last_event(lake, incident_id, name):
    return (lake.read("control.incident_events").where((F.col("incident_id") == incident_id) & (F.col("event") == name))
        .orderBy(F.col("at").desc()).first())


def incident_ids(lake, incident_id):
    return lake.read("control.incident_rows").where(F.col("incident_id") == incident_id).select(F.col("sale_id").alias("k"))
