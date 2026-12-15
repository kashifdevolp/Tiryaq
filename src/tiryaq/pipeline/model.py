"""The pipeline, declared once.

Each derived table states how a parent row maps to its key. The same declaration builds the table,
traces bad rows forward, and recomputes only the affected keys. No per-row lineage is stored.
"""
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

MEASURES = ("sales", "qty", "amount")


def make_key(*cols):
    return F.concat_ws("|", *[F.col(c).cast("string") for c in cols])


def _store_projection(lake, parent):
    return parent.select("sale_date", "store_id", F.lit(1).alias("sales"), "qty", "amount")


def _city_projection(lake, parent):
    # Left join: an unknown store must show up as UNKNOWN, not vanish from the totals.
    return (parent.join(F.broadcast(lake.read("dim.store")), "store_id", "left")
        .select("sale_date", F.coalesce("city", F.lit("UNKNOWN")).alias("city"), *MEASURES))


def _category_projection(lake, parent):
    return (parent.join(F.broadcast(lake.read("dim.product")), "product_id", "left")
        .select(F.trunc("sale_date", "month").alias("month"),
                F.coalesce("category", F.lit("UNKNOWN")).alias("category"),
                F.lit(1).alias("sales"), "qty", "amount"))


def _same_day(dates):
    return F.col("sale_date").isin(dates)


def _same_month(dates):
    cond = F.lit(False)
    for d in dates:
        cond |= (F.col("sale_date") >= F.lit(d)) & (F.col("sale_date") < F.add_months(F.lit(d), 1))
    return cond


@dataclass(frozen=True)
class Derived:
    name: str
    parent: str
    keys: tuple
    project: Callable
    prune: Callable      # dates found in the affected keys -> partition filter on the parent


DERIVED = (
    Derived("gold.daily_store", "silver.sales", ("sale_date", "store_id"), _store_projection, _same_day),
    Derived("gold.daily_city", "gold.daily_store", ("sale_date", "city"), _city_projection, _same_day),
    Derived("gold.monthly_category", "silver.sales", ("month", "category"), _category_projection, _same_month),
)
ORDER = ("silver.sales",) + tuple(d.name for d in DERIVED)
MAX_PRUNE = 400


def usable(raw) -> DataFrame:
    """Rows complete enough to become a sale. The rest stay in Bronze and surface as missing sales."""
    return (raw.where("malformed IS NULL AND sale_id IS NOT NULL AND store_id IS NOT NULL AND product_id IS NOT NULL "
                      "AND qty IS NOT NULL AND unit_price IS NOT NULL")
        .withColumn("sale_date", F.to_date(F.try_to_timestamp("sale_ts"))).where("sale_date IS NOT NULL"))


def compute_silver(lake, batches, decisions, ids=None) -> DataFrame:
    """Silver as a pure function of Bronze, the processed batches and the approved decisions."""
    b = usable(lake.read("bronze.sales_raw"))
    if ids is not None:
        # sale_id never changes, so every revision of a sale lives in one origin_date partition.
        days = [r[0] for r in ids.select(F.substring("k", 1, 8)).distinct().limit(MAX_PRUNE + 1).collect()]
        if len(days) <= MAX_PRUNE:
            b = b.where(F.col("origin_date").isin(days))
        b = b.join(ids.select(F.col("k").alias("sale_id")).distinct(), "sale_id", "left_semi")
    admitted = decisions.where("action = 'ADMIT'").select("sale_id", "batch_id").distinct()
    excluded = decisions.where("action = 'EXCLUDE'").select("sale_id").distinct()
    normal = b.where("batch_type = 'normal'").join(F.broadcast(batches), "batch_id", "left_semi")
    repair = b.where("batch_type = 'repair'").join(admitted, ["sale_id", "batch_id"], "left_semi")
    rows = normal.unionByName(repair).join(excluded, "sale_id", "left_anti")
    # The hash breaks ties the same way on every run when one revision arrives with two contents.
    tie = F.xxhash64("store_id", "terminal_id", "receipt_no", "line_no", "product_id", "sale_ts",
                     "qty", "unit_price", "batch_id")
    latest = Window.partitionBy("sale_id").orderBy(F.col("revision").desc(), tie)
    return (rows.withColumn("_rn", F.row_number().over(latest)).where("_rn = 1")
        .select(F.col("sale_id").alias("k"), "sale_date", "store_id", "terminal_id",
                "receipt_no", "line_no", "product_id", "revision", F.col("qty").cast("long").alias("qty"),
                "unit_price", (F.col("qty").cast("long") * F.col("unit_price")).alias("amount"),
                F.col("batch_id").alias("source_batch")))


def project_keys(lake, node, parent) -> DataFrame:
    """Forward trace: which keys of this table do these parent rows feed?"""
    return node.project(lake, parent).select(make_key(*node.keys).alias("k")).distinct()


def compute_derived(lake, node, parent, keys=None) -> DataFrame:
    if keys is not None:
        dates = [r[0] for r in keys.select(F.split("k", r"\|")[0]).distinct().limit(MAX_PRUNE + 1).collect()]
        if len(dates) <= MAX_PRUNE:
            parent = parent.where(node.prune(dates))
    rows = node.project(lake, parent).withColumn("k", make_key(*node.keys))
    if keys is not None:
        rows = rows.join(F.broadcast(keys.select("k").distinct()), "k", "left_semi")
    return rows.groupBy("k", *node.keys).agg(*[F.sum(m).cast("long").alias(m) for m in MEASURES])


def rebuild(lake, batches, decisions, live_parents=False):
    """Every table from Bronze, ignoring what is live. Yields (table, dataframe) in dependency order."""
    made = {"silver.sales": compute_silver(lake, batches, decisions)}
    yield "silver.sales", made["silver.sales"]
    for node in DERIVED:
        parent = lake.read(node.parent) if live_parents else made[node.parent]
        made[node.name] = compute_derived(lake, node, parent)
        yield node.name, made[node.name]
