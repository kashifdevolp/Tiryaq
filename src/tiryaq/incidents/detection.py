"""Run the quality rules on what changed, and open incidents."""
import hashlib
from datetime import UTC, datetime

from pyspark.sql import functions as F

from .. import quality
from ..pipeline import runs
from .quarantine import quarantine
from .store import CLOSED, event, listing


def detect(lake):
    """Open one incident per kind, store and day. Returns the new incident ids.

    Runs are marked as checked only after their incidents are open, so a crash here repeats the check
    instead of skipping it."""
    quality.refresh_profile(lake)
    checked = lake.read("control.checked_runs").select("run_id")
    unchecked = runs.finished(lake).join(checked, "run_id", "left_anti").select("run_id", "kind").collect()
    if any(r.kind == "BOOTSTRAP" for r in unchecked):
        scope = None
    else:
        scope = quality.touched_days(lake, lake.spark.createDataFrame([(r.run_id,) for r in unchecked], "run_id STRING"))
    state = {r.incident_id: r for r in listing(lake).collect()}
    found = []
    if unchecked:
        # Rows already in an open incident are being handled. Rows in a dismissed one were judged to be fine.
        # A healed row that looks wrong again is a new problem.
        repaired = [i for i, r in state.items() if r.state in ("HEALED", "PROVEN")]
        known = (lake.read("control.incident_rows").where(~F.col("incident_id").isin(repaired))
            .select(F.col("sale_id").alias("k")).distinct())
        for kind, rule in (("BAD_VALUE", quality.bad_values), ("DUPLICATE", quality.duplicates)):
            groups = {}
            for r in rule(lake, scope).join(known, "k", "left_anti").collect():
                groups.setdefault((r.store_id, r.sale_date), []).append(r.k)
            found += [(kind, store, day, sorted(ids), f"{len(ids)} rows") for (store, day), ids in groups.items()]
    gaps = {(r.store_id, r.sale_date): r for r in state.values() if r.kind == "MISSING" and r.state not in CLOSED}
    accepted = {(r.store_id, r.sale_date, r.detail) for r in state.values() if r.kind == "MISSING" and r.state == "DISMISSED"}
    for r in quality.incomplete_days(lake, scope).collect():
        detail = f"{r.expected_lines - r.got} of {r.expected_lines} lines missing"
        if (r.store_id, r.sale_date) not in gaps and (r.store_id, r.sale_date, detail) not in accepted:
            found.append(("MISSING", r.store_id, r.sale_date, [], detail))

    opened, number = [], lake.read("control.incidents").count()
    for kind, store, day, ids, detail in sorted(found, key=lambda f: f[:3]):
        number += 1
        iid = f"INC-{number:03d}-" + hashlib.sha256(repr((kind, store, day, ids, detail)).encode()).hexdigest()[:6]
        if ids:
            lake.rows("control.incident_rows", [(iid, i) for i in ids])
        lake.rows("control.incidents", [(iid, kind, store, day, detail)])
        quarantine(lake, iid, kind, store, day)
        event(lake, iid, "OPEN", note=detail)        # last, because an incident exists once it has an event
        opened.append(iid)
    if unchecked:
        lake.rows("control.checked_runs", [(r.run_id, datetime.now(UTC)) for r in unchecked])
    return opened
