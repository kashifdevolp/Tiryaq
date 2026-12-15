import pytest
from conftest import Crash, fix, land
from pyspark.sql import functions as F

from tiryaq import incidents, pipeline
from tiryaq.storage import Lease
from tiryaq.synthetic import generator

STEPS = ["logged", "started", *[f"applied:{t}" for t in pipeline.ORDER]]


def zero(d):
    return not any(d.values())


def test_detects_exactly_the_injected_faults(lake, world, by_kind):
    assert set(by_kind) == {"BAD_VALUE", "DUPLICATE", "MISSING"}
    where = {r.kind: (r.store_id, r.sale_date) for r in incidents.listing(lake).collect()}
    assert where == {"BAD_VALUE": (7, world.days[5]), "DUPLICATE": (3, world.days[8]), "MISSING": (12, world.days[14])}
    assert incidents.detect(lake) == []          # running it again opens nothing


def test_heals_all_three_to_ground_truth_and_touches_only_affected_rows(lake, world, by_kind):
    assert not zero(generator.diff_truth(lake, world))
    before = {t: {r.k: r.run_id for r in lake.read(t).select("k", "run_id").collect()} for t in pipeline.ORDER}
    allowed = {t: {r.k for r in lake.read("control.quarantine").where(F.col("table_name") == t).collect()} for t in pipeline.ORDER}
    for iid in by_kind.values():
        fix(lake, iid)
    assert zero(generator.diff_truth(lake, world))
    assert zero(incidents.prove_all(lake))
    for t in pipeline.ORDER:
        after = {r.k: r.run_id for r in lake.read(t).select("k", "run_id").collect()}
        rewritten = {k for k in before[t].keys() & after.keys() if before[t][k] != after[k]}
        assert rewritten <= allowed[t]
    assert {r.state for r in incidents.listing(lake).collect()} == {"PROVEN"}
    assert incidents.detect(lake) == []


def test_quarantine_flags_only_affected_rows_and_lifts_after_heal(lake, by_kind):
    flagged = {r.k for r in incidents.serving(lake, "gold.daily_store").where("trust = 'QUARANTINED'").collect()}
    assert flagged == {"2026-03-25|7", "2026-03-28|3", "2026-04-03|12"}
    fix(lake, by_kind["BAD_VALUE"])
    flagged = {r.k for r in incidents.serving(lake, "gold.daily_store").where("trust = 'QUARANTINED'").collect()}
    assert flagged == {"2026-03-28|3", "2026-04-03|12"}


@pytest.mark.parametrize("kind", ["BAD_VALUE", "DUPLICATE"])
@pytest.mark.parametrize("step", STEPS)
def test_crash_at_any_step_then_retry(lake, by_kind, crash_at, step, kind):
    iid = by_kind[kind]
    incidents.preview(lake, iid, "ayesha")
    incidents.approve(lake, iid, "bilal")
    crash_at(step)
    with pytest.raises(Crash):
        incidents.heal(lake, iid, "ayesha")
    crash_at(None)
    incidents.heal(lake, iid, "ayesha", takeover=True)
    assert incidents.get(lake, iid).state == "HEALED"
    assert zero(pipeline.prove(lake))
    healed = lake.read("control.runs").where((F.col("incident_id") == iid) & (F.col("status") == "DONE")).count()
    assert healed == 1


def test_repair_that_moves_a_sale_to_another_day_fixes_both_days(lake, world, by_kind, crash_at):
    """After a crash past Silver, only the key log still knows about the old day."""
    iid = by_kind["BAD_VALUE"]
    ids = [r.k for r in incidents.incident_ids(lake, iid).collect()]
    rows = [{**s, "revision": 3, "sale_ts": f"{world.days[9]} 10:00:00"} for s in world.clean if s["sale_id"] in ids]
    land(lake, "fix-moved", rows, "repair")
    old = lake.read("gold.daily_store").where("k = '2026-03-25|7'").first().sales
    incidents.preview(lake, iid, "ayesha")
    incidents.approve(lake, iid, "bilal")
    crash_at("applied:silver.sales")
    with pytest.raises(Crash):
        incidents.heal(lake, iid, "ayesha")
    crash_at(None)
    incidents.heal(lake, iid, "ayesha", takeover=True)
    assert lake.read("gold.daily_store").where("k = '2026-03-25|7'").first().sales == old - len(ids)
    assert zero(pipeline.prove(lake))


def test_new_data_for_the_same_day_arrives_between_approval_and_heal(lake, world, by_kind):
    iid = by_kind["BAD_VALUE"]
    incidents.preview(lake, iid, "ayesha")
    incidents.approve(lake, iid, "bilal")
    base = world.select(7, world.days[5], (0, 24))[0]
    land(lake, "load-late", [{**base, "sale_id": "20260325-007-500000", "receipt_no": 5000}])
    with Lease(lake) as lease:
        pipeline.load(lake, lease)
    incidents.heal(lake, iid, "ayesha")          # unrelated traffic does not void the approval
    assert zero(pipeline.prove(lake))


def test_proof_catches_silent_corruption(lake):
    lake.spark.sql(f"UPDATE {lake.ref('gold.daily_city')} SET amount = amount + 1 WHERE k = '2026-03-22|Lahore'")
    assert pipeline.prove(lake) == {"silver.sales": 0, "gold.daily_store": 0, "gold.daily_city": 2, "gold.monthly_category": 0}
