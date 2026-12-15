"""Databricks job entry point: `tiryaq-job <step> --catalog <catalog>`.

Written for serverless compute: Spark Connect only, no cache, no custom Spark settings, available-now
triggers. Approving and healing are not job steps on purpose. A job runs as its owner, so it cannot tell
who pressed the button. People do that in notebooks/review.py, where current_user() is the person."""
import argparse

from pyspark.sql import SparkSession

from .. import incidents
from ..storage import Fenced, Lake, Lease
from ..synthetic import generator, story

STEPS = ("setup", "sample-data", "fence-check", "load", "detect", "prove", "optimize", "demo")


def files_root(lake):
    """Landing files and stream checkpoints live in one Unity Catalog volume."""
    return f"/Volumes/{lake.catalog}/{lake.prefix}control/files"


def create_volume(lake):
    lake.spark.sql(f"CREATE VOLUME IF NOT EXISTS {lake.schema_ref('control')}.files")


def fence_check(lake):
    """Prove on this compute that a writer which lost its lease cannot write, for both kinds of write.

    Only stale writes are attempted, so when fencing works no table changes."""
    table = "control.price_profile"
    before = lake.read(table).count()
    stale = Lease(lake, tables=(table,)).acquire()
    with Lease(lake, takeover=True, tables=(table,)):
        probe = lake.frame(table, [(-1, 0, 0, 0, None)])
        for name, write in (("append", lambda: stale.append(table, probe)),
                            ("replace", lambda: stale.replace(table, probe, "product_id = -1"))):
            try:
                write()
            except Fenced:
                pass
            else:
                raise SystemExit(f"fencing is broken on this compute: a stale {name} was accepted")
            if lake.read(table).count() != before:
                lake.spark.sql(f"DELETE FROM {lake.ref(table)} WHERE product_id = -1")
                raise SystemExit(f"fencing is broken on this compute: a stale {name} reached the table")
    print("fencing works: a stale append and a stale replace both changed nothing")


def run(spark, step, catalog, prefix="tiryaq_", files=None):
    lake = Lake(spark, catalog=catalog, prefix=prefix)
    files = files or files_root(lake)
    if step == "setup":
        lake.create()
        if files.startswith("/Volumes/"):
            create_volume(lake)
    elif step == "sample-data":
        world = generator.World()
        story.seed_dimensions(lake, world)
        for batch, rows in generator.faulty_feed(world, f"{files}/landing").items():
            generator.write_batch(f"{files}/landing", batch, rows, "repair")
    elif step == "fence-check":
        fence_check(lake)
    elif step == "load":
        print("run:", story.ingest_and_load(lake, files) or "nothing new to load")
    elif step == "detect":
        print("opened:", incidents.detect(lake) or "none")
        story.print_incidents(lake)
    elif step == "prove":
        if not story.print_proof(lake):
            raise SystemExit("live tables differ from a full rebuild")
    elif step == "optimize":
        lake.optimize()
    elif step == "demo":
        demo(spark, catalog, prefix, files if not files.startswith("/Volumes/") else None)


def demo(spark, catalog, prefix, files=None):
    """The full story in its own schemas, named <prefix>demo_*, which are dropped and rebuilt each time."""
    lake = Lake(spark, catalog=catalog, prefix=f"{prefix}demo_")
    for schema in ("bronze", "silver", "gold", "dim", "control"):
        spark.sql(f"DROP SCHEMA IF EXISTS {lake.schema_ref(schema)} CASCADE")
    spark.sql(f"CREATE SCHEMA {lake.schema_ref('control')}")
    if not files:
        create_volume(lake)
        files = files_root(lake)
    if not story.tell(lake, files, generator.World()):
        raise SystemExit("the demo did not end in a proven state")


def main():
    p = argparse.ArgumentParser(prog="tiryaq-job")
    p.add_argument("step", choices=STEPS)
    p.add_argument("--catalog", required=True)
    p.add_argument("--prefix", default="tiryaq_", help="schemas are named <prefix>bronze, <prefix>silver and so on")
    a = p.parse_args()
    if not (a.prefix.isidentifier() and a.catalog.replace("-", "_").isidentifier()):
        p.error("catalog and prefix may contain only letters, digits and underscores")
    run(SparkSession.builder.getOrCreate(), a.step, a.catalog, a.prefix)
