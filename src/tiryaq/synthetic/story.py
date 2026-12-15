"""The whole story from bad data to proof. The same code runs locally and on Databricks."""
from pathlib import Path

from pyspark.sql import functions as F

from .. import incidents, pipeline
from ..storage import Lease
from . import generator


def seed_dimensions(lake, world):
    if lake.read("dim.store").isEmpty():
        for name, rows in world.dims().items():
            lake.rows(name, rows)


def ingest_and_load(lake, files):
    pipeline.ingest_files(lake, f"{files}/landing", f"{files}/checkpoints/bronze")
    with Lease(lake) as lease:
        return pipeline.load(lake, lease)


def print_incidents(lake):
    print(f"{'INCIDENT':<16}{'STATE':<11}{'KIND':<11}{'STORE':<7}{'DAY':<12}DETAIL")
    for r in incidents.listing(lake).collect():
        print(f"{r.incident_id:<16}{r.state:<11}{r.kind:<11}{r.store_id:<7}{r.sale_date!s:<12}{r.detail}")


def print_trace(lake, iid):
    for table, (hit, total) in incidents.trace(lake, iid).items():
        print(f"  {table:<24}{hit:>8,} of {total:>10,} rows affected")


def print_preview(lake, iid, actor, limit=5):
    plan, digest = incidents.preview(lake, iid, actor)
    for table in pipeline.ORDER:
        ch = plan.changes(lake, table)
        print(f"  {table}: {ch.count()} rows change")
        for r in ch.orderBy("k").limit(limit).collect():
            old = f"{r.old.amount / 100:,.2f}" if r.old else "(none)"
            new = f"{r.new.amount / 100:,.2f}" if r.new else "(removed)"
            print(f"      {r.k:<26} Rs {old:>16}  ->  Rs {new:>16}")
    print(f"  plan {digest}")


def print_proof(lake, actor="system"):
    diff = incidents.prove_all(lake, actor)
    for table, n in diff.items():
        print(f"  {table:<24} rows different from a full rebuild: {n}")
    return not any(diff.values())


def tell(lake, files, world):
    """Expects empty tables and an empty `files` folder. Returns True when everything is proven."""
    files = Path(files)
    lake.create()
    seed_dimensions(lake, world)
    print(f"\n[1] Source sends {len(world.clean):,} sales, with three faults hidden inside")
    repairs = generator.faulty_feed(world, files / "landing")
    ingest_and_load(lake, files)
    print(f"    Gold rows that are wrong: {generator.diff_truth(lake, world)}")
    print("\n[2] Detect and quarantine")
    opened = incidents.detect(lake)
    print_incidents(lake)
    for iid in opened:
        print(f"  {iid}")
        print_trace(lake, iid)
    print("\n[3] The source has not sent repairs yet, so Tiryaq refuses to guess")
    try:
        incidents.preview(lake, opened[0], "ayesha")
    except incidents.NotReady as e:
        print(f"    {e}")
    print("\n[4] Repairs arrive. They are stored but change nothing until approved")
    for batch, rows in repairs.items():
        generator.write_batch(files / "landing", batch, rows, "repair")
    ingest_and_load(lake, files)
    for iid in opened:
        print(f"\n[5] {iid}: preview by ayesha, approval by bilal, heal")
        print_preview(lake, iid, "ayesha", limit=2)
        try:
            incidents.approve(lake, iid, "ayesha")
        except PermissionError as e:
            print(f"    ayesha tries to approve: refused, {e}")
        incidents.approve(lake, iid, "bilal")
        run_id, _ = incidents.heal(lake, iid, "ayesha")
        touched = {t: lake.read(t).where(F.col("run_id") == run_id).count() for t in pipeline.ORDER}
        print(f"    healed by {run_id}, rows changed: {touched}")
    print("\n[6] Prove")
    ok = print_proof(lake)
    truth = generator.diff_truth(lake, world)
    print(f"  against ground truth computed without Spark: {truth}")
    print_incidents(lake)
    ok = ok and not any(truth.values())
    print("\nRESULT:", "PROVEN, difference 0" if ok else "FAILED")
    return ok
