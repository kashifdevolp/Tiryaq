"""Read-only queries behind the dashboard. Everything returned is plain Python."""
from datetime import datetime

from pyspark.sql import functions as F

from .. import incidents
from ..pipeline import ORDER


def _aware(v):
    """PySpark returns timestamps in this machine's local time with no zone attached. Attach it."""
    return v.astimezone() if isinstance(v, datetime) else v


def _rows(df):
    return [{k: _aware(v) for k, v in r.asDict(recursive=True).items()} for r in df.collect()]


def incident_list(lake):
    return _rows(incidents.listing(lake))


def timeline(lake, incident_id=None):
    ev = lake.read("control.incident_events")
    if incident_id:
        ev = ev.where(F.col("incident_id") == incident_id)
    return _rows(ev.orderBy(F.col("at").desc()))


def daily(lake):
    """Sales per day and city, with how much of it comes from quarantined rows."""
    q = incidents.serving(lake, "gold.daily_city")
    return _rows(q.select("sale_date", "city", "sales", "qty", (F.col("amount") / 100).alias("amount"), "trust")
        .orderBy("sale_date", "city"))


def categories(lake):
    q = incidents.serving(lake, "gold.monthly_category")
    return _rows(q.select("month", "category", "sales", (F.col("amount") / 100).alias("amount"), "trust"))


def trust(lake):
    out = {}
    for t in ORDER:
        r = incidents.serving(lake, t).agg(F.count("*").alias("n"), F.count_if(F.col("trust") == "OK").alias("ok")).first()
        out[t] = (r.ok, r.n)
    return out


def heal_stats(lake):
    ev = lake.read("control.incident_events").groupBy("incident_id").agg(
        F.min(F.when(F.col("event") == "OPEN", F.col("at"))).alias("opened"),
        F.max(F.when(F.col("event") == "HEALED", F.col("at"))).alias("healed"))
    r = (ev.where("healed IS NOT NULL").select((F.col("healed").cast("double") - F.col("opened").cast("double")).alias("s"))
        .agg(F.count("*").alias("n"), F.median("s").alias("median_s")).first())
    proof = lake.read("control.incident_events").where("event = 'PROVEN'").agg(F.max("at")).first()[0]
    return {"healed": r.n, "median_s": r.median_s, "last_proof": _aware(proof)}


def runs(lake):
    r = lake.read("control.runs").groupBy("run_id", "kind").agg(
        F.min("at").alias("started"), F.max(F.when(F.col("status") == "DONE", F.col("at"))).alias("finished"),
        F.max("epoch").alias("epoch"), F.max("incident_id").alias("incident_id"))
    return _rows(r.withColumn("seconds", F.round(F.col("finished").cast("double") - F.col("started").cast("double"), 1))
        .orderBy(F.col("started").desc()).limit(200))


def tables(lake):
    out = []
    for t in ("bronze.sales_raw", *ORDER):
        d = lake.spark.sql(f"DESCRIBE DETAIL {lake.ref(t)}").first()
        out.append({"table": t, "rows": lake.read(t).count(), "files": d.numFiles, "size_mb": round(d.sizeInBytes / 1e6, 2),
                    "last_change": _aware(d.lastModified)})
    return out


def lease(lake):
    return lake.read("control.lease").first().asDict()


def explore(lake, table, trust_filter=None, text="", limit=1000):
    q = incidents.serving(lake, table).drop("run_id")
    if trust_filter:
        q = q.where(F.col("trust") == trust_filter)
    if text:
        q = q.where(F.col("k").contains(text))
    return _rows(q.orderBy("k").limit(limit))
