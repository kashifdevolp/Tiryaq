"""Which rows can be trusted right now."""
from pyspark.sql import functions as F

from ..pipeline.model import DERIVED, make_key, project_keys
from .store import CLOSED, incident_ids, listing


def quarantine(lake, incident_id, kind, store, day):
    """Flag the affected keys in every table. Everything else keeps serving."""
    if kind == "MISSING":
        # The lost rows are unknown, so assume they could have been any product.
        rows = (lake.read("dim.product").select("product_id").withColumn("k", F.lit(None).cast("string"))
            .withColumn("sale_date", F.lit(day)).withColumn("store_id", F.lit(store))
            .withColumn("qty", F.lit(0)).withColumn("amount", F.lit(0)))
    else:
        ids = incident_ids(lake, incident_id)
        rows = lake.read("silver.sales").join(ids, "k", "left_semi")
        lake.append("control.quarantine", ids.select(F.lit(incident_id).alias("incident_id"),
                                                     F.lit("silver.sales").alias("table_name"), "k"))
    images = {"silver.sales": rows}
    for node in DERIVED:
        keys = project_keys(lake, node, images[node.parent])
        images[node.name] = node.project(lake, images[node.parent]).withColumn("k", make_key(*node.keys))
        lake.append("control.quarantine", keys.select(F.lit(incident_id).alias("incident_id"),
                                                      F.lit(node.name).alias("table_name"), "k"))


def trace(lake, incident_id):
    """table -> (affected keys, total rows)"""
    q = lake.read("control.quarantine").where(F.col("incident_id") == incident_id)
    hit = {r.table_name: r["count"] for r in q.groupBy("table_name").count().collect()}
    return {t: (hit.get(t, 0), lake.read(t).count()) for t in ("silver.sales", *[d.name for d in DERIVED])}


def serving(lake, table):
    """What consumers read: every row, with a trust flag."""
    still_open = listing(lake).where(~F.col("state").isin(*CLOSED)).select("incident_id")
    q = (lake.read("control.quarantine").where(F.col("table_name") == table).join(still_open, "incident_id", "left_semi")
        .groupBy("k").agg(F.sort_array(F.collect_set("incident_id")).alias("incidents")))
    return lake.read(table).join(q, "k", "left").withColumn(
        "trust", F.when(F.col("incidents").isNull(), "OK").otherwise("QUARANTINED"))
