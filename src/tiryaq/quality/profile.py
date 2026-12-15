"""The usual price range of each product, learned from its own recent sales."""
from datetime import UTC, datetime

from pyspark.sql import functions as F

WINDOW_DAYS = 30
SPREADS = 3          # how many interquartile ranges beyond the quartiles still count as usual
MIN_SPREAD = 0.3     # and never narrower than this share of the median, so fixed prices can have a sale


def refresh_profile(lake, today=None):
    """Rebuild at most once a day. Quartiles barely move when a minority of rows is wrong, so one bad
    batch cannot teach the profile to accept itself."""
    today = today or datetime.now(UTC).date()
    if lake.read("control.price_profile").agg(F.max("as_of")).first()[0] == today:
        return False
    last = lake.read("gold.daily_store").agg(F.max("sale_date")).first()[0]
    if last is None:
        return False
    recent = lake.read("silver.sales").where(F.col("sale_date") > F.date_sub(F.lit(last), WINDOW_DAYS))
    q = (recent.groupBy("product_id").agg(F.percentile_approx("unit_price", [0.25, 0.5, 0.75], 1000).alias("q"),
                                          F.count("*").alias("samples"))
        .withColumn("spread", F.greatest(SPREADS * (F.col("q")[2] - F.col("q")[0]), MIN_SPREAD * F.col("q")[1])))
    rows = q.select("product_id",
                    F.greatest(F.col("q")[0] - F.col("spread"), F.col("q")[1] * 0.1).alias("low"),
                    (F.col("q")[2] + F.col("spread")).alias("high"), "samples", F.lit(today).alias("as_of"))
    lake.write("control.price_profile", rows, "overwrite", replaceWhere="true")
    return True
