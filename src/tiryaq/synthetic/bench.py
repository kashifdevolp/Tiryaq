"""Measure a heal against a full rebuild on the same machine and data."""
import json
import os
import platform
import shutil
import statistics
import sys
import time
from datetime import date

from pyspark.sql import functions as F

from .. import incidents, pipeline
from ..storage import Lake, Lease


def _generate(lake, rows, days=120, stores=100, products=200):
    spark = lake.spark
    lake.append("dim.store", spark.range(1, stores + 1).select(F.col("id").cast("int").alias("store_id"),
                F.concat(F.lit("City"), F.col("id") % 20).alias("city")))
    lake.append("dim.product", spark.range(1, products + 1).select(F.col("id").cast("int").alias("product_id"),
                F.concat(F.lit("Cat"), F.col("id") % 12).alias("category"),
                (F.lit(10_000) + (F.col("id") * 7919) % 400_000).alias("list_price")))
    price = F.lit(10_000) + (F.col("product_id") * 7919) % 400_000
    base = (spark.range(rows).withColumn("store_id", (F.col("id") % stores + 1).cast("int"))
        .withColumn("d", F.date_add(F.lit(date(2026, 1, 1)), ((F.col("id") / stores).cast("long") % days).cast("int")))
        .withColumn("product_id", (F.pmod(F.xxhash64("id"), F.lit(products)) + 1).cast("int"))
        .withColumn("bad", (F.col("store_id") == 7) & (F.col("d") == F.lit(date(2026, 3, 1))))
        .select(F.format_string("%s-%03d-%09d", F.date_format("d", "yyyyMMdd"), "store_id", "id").alias("sale_id"),
                F.lit(1).alias("revision"), "store_id", F.lit(1).alias("terminal_id"), F.col("id").alias("receipt_no"),
                F.lit(1).alias("line_no"), "product_id", F.concat(F.col("d").cast("string"), F.lit(" 12:00:00")).alias("sale_ts"),
                (F.col("id") % 5 + 1).cast("int").alias("qty"), price.alias("good"), "bad",
                F.lit(None).cast("string").alias("malformed"), F.date_format("d", "yyyyMMdd").alias("origin_date"),
                F.current_timestamp().alias("ingested_at")))
    lake.append("bronze.sales_raw", base.withColumn("unit_price", F.when(F.col("bad"), F.col("good") * 100).otherwise(F.col("good")))
        .withColumn("batch_id", F.lit("load")).withColumn("batch_type", F.lit("normal")).repartition("origin_date"))
    lake.append("bronze.sales_raw", base.where("bad").withColumn("unit_price", F.col("good")).withColumn("revision", F.lit(2))
        .withColumn("batch_id", F.lit("fix")).withColumn("batch_type", F.lit("repair")).coalesce(1))


def bench(spark, data, rows, repeat):
    work = data.parent / "bench"
    if work.exists():
        shutil.rmtree(work)
    base = Lake(spark, root=work / "base")
    base.create()
    print(f"generating {rows:,} rows")
    _generate(base, rows)
    with Lease(base) as lease:
        pipeline.load(base, lease)
    (iid,) = incidents.detect(base)
    heals, rebuilds, affected = [], [], {}
    for i in range(repeat):
        root = work / f"run{i}"
        shutil.copytree(work / "base", root)
        lake = Lake(spark, root=root)
        incidents.preview(lake, iid, "bench-a")
        incidents.approve(lake, iid, "bench-b")
        t = time.perf_counter()
        run_id, _ = incidents.heal(lake, iid, "bench-a")
        heals.append(time.perf_counter() - t)
        affected = {x: lake.read(x).where(F.col("run_id") == run_id).count() for x in pipeline.ORDER}
        t = time.perf_counter()
        for table, df in pipeline.rebuild(lake, pipeline.processed_batches(lake), pipeline.active_decisions(lake)):
            out = df.write.format("delta")
            if table == "silver.sales":
                out = out.partitionBy("sale_date")
            out.save(str(root / "shadow" / table))
        rebuilds.append(time.perf_counter() - t)
        diff = pipeline.prove(lake)
        if any(diff.values()):
            sys.exit(f"benchmark invalid, heal was not exact: {diff}")
        print(f"run {i + 1}: heal {heals[-1]:.1f} s, rebuild {rebuilds[-1]:.1f} s, difference 0")
        shutil.rmtree(root)
    result = {"rows": rows, "rows_healed": affected, "heal_s": [round(x, 1) for x in heals],
              "rebuild_s": [round(x, 1) for x in rebuilds], "heal_median_s": round(statistics.median(heals), 1),
              "rebuild_median_s": round(statistics.median(rebuilds), 1),
              "machine": f"{platform.machine()}, {os.cpu_count()} cores, local Spark"}
    print(json.dumps(result, indent=2))
    shutil.rmtree(work)
    return 0
