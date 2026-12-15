"""Detection rules.

Each rule takes `scope`: the (sale_date, store_id) pairs that changed since the last check. None means
check everything. Reading only the changed days keeps the cost of a check tied to new data, not history."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from ..pipeline.model import MAX_PRUNE

FINGERPRINT = ("store_id", "terminal_id", "receipt_no", "line_no")
MIN_SAMPLES = 30         # below this a product has no reliable profile
LIST_FACTOR = 10         # the fallback: this far from the list price is wrong for any product


def touched_days(lake, runs):
    """Store-days changed by these runs, read from the key log rather than from the data."""
    keys = lake.read("control.run_keys").where("table_name = 'gold.daily_store'").join(runs, "run_id", "left_semi")
    part = F.split("k", r"\|")
    return keys.select(part[0].cast("date").alias("sale_date"), part[1].cast("int").alias("store_id")).distinct()


def _sales(lake, scope):
    s = lake.read("silver.sales")
    if scope is None:
        return s
    days = [r[0] for r in scope.select("sale_date").distinct().limit(MAX_PRUNE + 1).collect()]
    if len(days) <= MAX_PRUNE:
        s = s.where(F.col("sale_date").isin(days))      # partition pruning
    return s.join(F.broadcast(scope), ["sale_date", "store_id"], "left_semi")


def priced_right(lake, rows):
    """Adds `usual`: is this a believable quantity and price for this product?"""
    profile = lake.read("control.price_profile").where(F.col("samples") >= MIN_SAMPLES).select("product_id", "low", "high")
    listed = lake.read("dim.product").select("product_id", "list_price")
    price = F.col("unit_price")
    learned = F.col("low").isNull() | price.between(F.col("low"), F.col("high"))
    near_list = F.col("list_price").isNull() | (
        (price <= F.col("list_price") * LIST_FACTOR) & (price * LIST_FACTOR >= F.col("list_price")))
    return (rows.join(F.broadcast(listed), "product_id", "left").join(F.broadcast(profile), "product_id", "left")
        .withColumn("usual", learned & near_list & (F.col("qty") > 0)).drop("low", "high", "list_price"))


def bad_values(lake, scope=None):
    return priced_right(lake, _sales(lake, scope)).where(~F.col("usual")).select("store_id", "sale_date", "k")


def duplicates(lake, scope=None):
    """The same receipt line under two sale_ids. Primary-key deduplication cannot see these.
    The copy that reached Bronze first is kept."""
    s = _sales(lake, scope).where("receipt_no IS NOT NULL").select("k", "sale_date", *FINGERPRINT)
    twice = s.groupBy("sale_date", *FINGERPRINT).count().where("count > 1").drop("count")
    s = s.join(twice, ["sale_date", *FINGERPRINT], "left_semi")
    origins = [r[0] for r in s.select(F.substring("k", 1, 8)).distinct().limit(MAX_PRUNE + 1).collect()]
    raw = lake.read("bronze.sales_raw")
    if len(origins) <= MAX_PRUNE:
        raw = raw.where(F.col("origin_date").isin(origins))
    first = raw.groupBy(F.col("sale_id").alias("k")).agg(F.min("ingested_at").alias("seen"))
    order = Window.partitionBy("sale_date", *FINGERPRINT).orderBy("seen", "k")
    return (s.join(first, "k").withColumn("n", F.row_number().over(order)).where("n > 1")
        .select("store_id", "sale_date", "k"))


def missing_lines(lake, days):
    """Of these store-days, the ones with fewer distinct receipt lines than the store says it sent."""
    got = _sales(lake, days).groupBy("store_id", "sale_date").agg(F.countDistinct(*FINGERPRINT).alias("got"))
    return (lake.read("dim.manifest").join(days, ["store_id", "sale_date"], "left_semi")
        .join(got, ["store_id", "sale_date"], "left").withColumn("got", F.coalesce("got", F.lit(0)))
        .where("got < expected_lines"))


def incomplete_days(lake, scope=None):
    """Gold's row count finds most gaps without touching Silver. A duplicate can hide a gap there,
    so the days that changed are counted exactly as well."""
    manifest = lake.read("dim.manifest").select("store_id", "sale_date", "expected_lines")
    if scope is None:
        return missing_lines(lake, manifest.select("sale_date", "store_id"))
    gold = lake.read("gold.daily_store").select("store_id", "sale_date", "sales")
    short = (manifest.join(gold, ["store_id", "sale_date"], "left").where("coalesce(sales, 0) < expected_lines")
        .select("sale_date", "store_id"))
    return missing_lines(lake, short.union(scope.select("sale_date", "store_id")).distinct())
