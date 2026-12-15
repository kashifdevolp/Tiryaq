"""Apply a plan so that a crash at any point can be finished by the next writer."""
import uuid

from pyspark.sql import functions as F

from . import faults, runs
from .model import DERIVED, MAX_PRUNE, ORDER, compute_derived, compute_silver, rebuild
from .plan import build_plan

NODES = {d.name: d for d in DERIVED}


def _period_filter(column, values):
    """A predicate over the partition or period column. Very wide changes use a range."""
    if len(values) > MAX_PRUNE:
        return f"{column} BETWEEN DATE'{min(values)}' AND DATE'{max(values)}'"
    listed = ", ".join(f"DATE'{v}'" for v in sorted(values))
    return f"{column} IN ({listed})"


def _swap(lake, lease, table, keys, new, run_id):
    """Replace exactly these keys in one atomic commit.

    The commit rewrites the days the keys fall in. Every other row in those days is copied as it was, and
    a recomputed row that did not change keeps its old run_id, so run_id still says who changed what."""
    live, cols = lake.read(table), [c for c in new.columns if c != "k"]
    if table in NODES:
        period = NODES[table].keys[0]
        days = keys.select(F.split("k", r"\|")[0].alias("d"))
    else:
        period = "sale_date"        # a sale can leave one day and arrive in another, so take both
        old = live.join(keys, "k", "left_semi").select(F.col(period).alias("d"))
        days = old.union(new.select(F.col(period).alias("d")))
    values = {str(r.d) for r in days.distinct().collect()}
    if not values:
        return
    where = _period_filter(period, values)
    live = live.where(where)
    was = live.select("k", F.struct(*cols).alias("_was"), F.col("run_id").alias("_by"))
    fresh = (new.join(was, "k", "left")
        .withColumn("run_id", F.when(F.struct(*cols).eqNullSafe(F.col("_was")), F.col("_by")).otherwise(F.lit(run_id))))
    kept = live.join(keys, "k", "left_anti")
    lease.replace(table, kept.unionByName(fresh.select(*live.columns)), where)


def _apply(lake, lease, run_id, kind, incident_id):
    """Idempotent: outputs depend only on the logged keys and the current parents."""
    batches, decisions = runs.processed_batches(lake), runs.active_decisions(lake)
    if kind == "BOOTSTRAP":
        for table, df in rebuild(lake, batches, decisions, live_parents=True):
            lease.replace(table, df.withColumn("run_id", F.lit(run_id)), "true")
            faults.crashpoint(f"applied:{table}")
    else:
        logged = lake.read("control.run_keys").where(F.col("run_id") == run_id)
        for table in ORDER:
            keys = logged.where(F.col("table_name") == table).select("k").distinct()
            if table in NODES:
                new = compute_derived(lake, NODES[table], lake.read(NODES[table].parent), keys)
            else:
                new = compute_silver(lake, batches, decisions, keys)
            _swap(lake, lease, table, keys, new, run_id)
            faults.crashpoint(f"applied:{table}")
    runs.log(lake, lease, run_id, kind, "DONE", incident_id=incident_id)


def execute(lake, lease, kind, plan=None, batches=(), decisions=None, incident_id=None):
    """Write-ahead: log keys and decisions, commit with STARTED, then apply.

    The keys must be durable first. Once Silver is healed, the old image that says which
    Gold rows to fix no longer exists."""
    run_id = f"{kind.lower()}-{uuid.uuid4().hex[:10]}"
    if plan:
        for table, keys in plan.keys.items():
            lake.append("control.run_keys", keys.select(F.lit(run_id).alias("run_id"), F.lit(table).alias("table_name"), "k"))
    if decisions is not None:
        lake.append("control.decisions", decisions.withColumn("run_id", F.lit(run_id)))
    if plan and lake.caches:
        lake.spark.catalog.clearCache()     # otherwise every write below also refreshes the cached plan
    faults.crashpoint("logged")
    runs.log(lake, lease, run_id, kind, "STARTED", batches, incident_id)
    faults.crashpoint("started")
    _apply(lake, lease, run_id, kind, incident_id)
    return run_id


def resume(lake, lease):
    """Finish any run that committed STARTED but never DONE. Call after acquiring the lease."""
    pending = (runs.started(lake).join(runs.finished(lake).select("run_id"), "run_id", "left_anti")
        .orderBy("at").collect())
    for r in pending:
        _apply(lake, lease, r.run_id, r.kind, r.incident_id)
    return [r.run_id for r in pending]


def load(lake, lease):
    """Process newly landed normal batches. Repair batches wait for an approved incident."""
    resume(lake, lease)
    done = runs.processed_batches(lake)
    raw = lake.read("bronze.sales_raw").where("batch_type = 'normal' AND malformed IS NULL AND batch_id IS NOT NULL")
    new = sorted(r[0] for r in raw.select("batch_id").distinct().join(done, "batch_id", "left_anti").collect())
    if not new:
        return None
    if done.isEmpty():
        return execute(lake, lease, "BOOTSTRAP", batches=new)
    ids = raw.where(F.col("batch_id").isin(new) & F.col("sale_id").isNotNull()).select(F.col("sale_id").alias("k"))
    seen = done.union(lake.spark.createDataFrame([(b,) for b in new], "batch_id STRING"))
    return execute(lake, lease, "LOAD", build_plan(lake, ids, seen, runs.active_decisions(lake)), batches=new)
