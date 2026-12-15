"""Prepare, approve, heal, prove. Each step leaves an event, and the preparer cannot approve."""
from pyspark.sql import functions as F

from .. import pipeline, quality
from ..pipeline.model import usable
from ..storage import Lease
from .store import CLOSED, NotReady, event, get, incident_ids, last_event, listing


def proposal(lake, incident_id):
    """Decisions this incident needs, or NotReady. Tiryaq never invents a value."""
    inc = get(lake, incident_id)
    ids = incident_ids(lake, incident_id)
    if inc.kind == "DUPLICATE":
        d = ids.select(F.lit("EXCLUDE").alias("action"), F.col("k").alias("sale_id"), F.lit(None).cast("string").alias("batch_id"))
        return d.withColumn("incident_id", F.lit(incident_id))
    repair = usable(lake.read("bronze.sales_raw")).where("batch_type = 'repair'")
    silver = lake.read("silver.sales")
    if inc.kind == "BAD_VALUE":
        live = silver.join(ids, "k", "left_semi").select(F.col("k").alias("sale_id"), F.col("revision").alias("live_rev"))
        ok = quality.priced_right(lake, repair.join(live, "sale_id").where("revision > live_rev")).where("usual")
        need, have = ids.count(), ok.select("sale_id").distinct().count()
    else:
        ok = (repair.where((F.col("store_id") == inc.store_id) & (F.col("sale_date") == F.lit(inc.sale_date)))
            .join(silver.select(F.col("k").alias("sale_id")), "sale_id", "left_anti"))
        day = lake.spark.createDataFrame([(inc.sale_date, inc.store_id)], "sale_date DATE, store_id INT")
        m = quality.missing_lines(lake, day).first()
        need = m.expected_lines - m.got if m else 0
        have = ok.select(*quality.rules.FINGERPRINT).distinct().count()
    if have != need:
        raise NotReady(f"{incident_id}: the source has supplied {have} of {need} repair rows. Rows stay quarantined.")
    return ok.select(F.lit("ADMIT").alias("action"), "sale_id", "batch_id").distinct().withColumn("incident_id", F.lit(incident_id))


def _plan(lake, incident_id):
    d = proposal(lake, incident_id)
    current = pipeline.active_decisions(lake).select("action", "sale_id", "batch_id")
    combined = current.unionByName(d.select("action", "sale_id", "batch_id"))
    return d, pipeline.build_plan(lake, d.select(F.col("sale_id").alias("k")), pipeline.processed_batches(lake), combined)


def preview(lake, incident_id, actor):
    if get(lake, incident_id).state in CLOSED:
        raise NotReady(f"{incident_id} is already closed")
    _, plan = _plan(lake, incident_id)
    digest = plan.fingerprint(lake)
    event(lake, incident_id, "PREVIEWED", actor, digest)
    return plan, digest


def approve(lake, incident_id, actor):
    seen = last_event(lake, incident_id, "PREVIEWED")
    if not seen or get(lake, incident_id).state in CLOSED:
        raise NotReady(f"{incident_id} has nothing to approve")
    if seen.actor == actor:
        raise PermissionError("the person who prepared a fix cannot approve it")
    event(lake, incident_id, "APPROVED", actor, seen.plan_hash)
    return seen.plan_hash


def dismiss(lake, incident_id, actor, reason):
    """Close an incident because the data was right. Nothing is rewritten, and the same rows do not reopen it."""
    reason = (reason or "").strip()
    if not reason:
        raise NotReady("a reason is required to dismiss an incident")
    if get(lake, incident_id).state in CLOSED:
        raise NotReady(f"{incident_id} is already closed")
    event(lake, incident_id, "DISMISSED", actor, note=reason)


def heal(lake, incident_id, actor, takeover=False):
    with Lease(lake, takeover=takeover) as lease:
        resumed = pipeline.resume(lake, lease)
        prior = lake.read("control.runs").where((F.col("incident_id") == incident_id) & (F.col("status") == "DONE")).first()
        if prior:
            # Healed before a crash could record it, or already closed. Either way, do not repeat.
            if get(lake, incident_id).state not in CLOSED:
                event(lake, incident_id, "HEALED", actor, note=prior.run_id)
            return prior.run_id, resumed
        ok = last_event(lake, incident_id, "APPROVED")
        if get(lake, incident_id).state == "DISMISSED":
            raise NotReady(f"{incident_id} was dismissed")
        if not ok:
            raise PermissionError(f"{incident_id} has not been approved")
        decisions, plan = _plan(lake, incident_id)
        if plan.fingerprint(lake) != ok.plan_hash:
            raise PermissionError("the data changed after approval, so the fix must be previewed and approved again")
        run_id = pipeline.execute(lake, lease, "HEAL", plan, decisions=decisions, incident_id=incident_id)
        event(lake, incident_id, "HEALED", actor, note=run_id)
        return run_id, resumed


def prove_all(lake, actor="system"):
    """Compare live tables with a full rebuild, then mark healed incidents PROVEN."""
    with Lease(lake) as lease:
        pipeline.resume(lake, lease)
        diff = pipeline.prove(lake)
        if not any(diff.values()):
            for r in listing(lake).where("state = 'HEALED'").collect():
                event(lake, r.incident_id, "PROVEN", actor, note="full rebuild difference: 0")
        return diff
