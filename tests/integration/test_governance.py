import pytest
from conftest import land

from tiryaq import incidents, pipeline
from tiryaq.storage import Lease


def test_no_heal_without_approval(lake, by_kind):
    with pytest.raises(PermissionError, match="not been approved"):
        incidents.heal(lake, by_kind["BAD_VALUE"], "ayesha")


def test_preparer_cannot_approve(lake, by_kind):
    incidents.preview(lake, by_kind["BAD_VALUE"], "ayesha")
    with pytest.raises(PermissionError, match="cannot approve"):
        incidents.approve(lake, by_kind["BAD_VALUE"], "ayesha")


def test_approval_is_void_if_the_repair_changes(lake, world, by_kind):
    iid = by_kind["BAD_VALUE"]
    incidents.preview(lake, iid, "ayesha")
    incidents.approve(lake, iid, "bilal")
    ids = {r.k for r in incidents.incident_ids(lake, iid).collect()}
    land(lake, "fix-again", [{**s, "revision": 3, "qty": s["qty"] + 1} for s in world.clean if s["sale_id"] in ids], "repair")
    with pytest.raises(PermissionError, match="changed after approval"):
        incidents.heal(lake, iid, "ayesha")


def test_repair_rows_outside_the_incident_are_not_admitted(lake, world, by_kind):
    other = world.select(1, world.days[0], (0, 24))[0]
    land(lake, "sneaky", [{**other, "revision": 9, "qty": 999}], "repair")
    with Lease(lake) as lease:
        pipeline.load(lake, lease)
    incidents.preview(lake, by_kind["BAD_VALUE"], "ayesha")
    incidents.approve(lake, by_kind["BAD_VALUE"], "bilal")
    incidents.heal(lake, by_kind["BAD_VALUE"], "ayesha")
    assert lake.read("silver.sales").where(f"k = '{other['sale_id']}'").first().qty == other["qty"]


def test_refuses_a_repair_that_is_itself_bad_or_incomplete(lake, by_kind):
    iid = by_kind["BAD_VALUE"]
    lake.spark.sql(f"UPDATE {lake.ref('bronze.sales_raw')} SET unit_price = unit_price * 100 "
                   "WHERE batch_id = 'fix-prices' AND sale_id = (SELECT min(sale_id) FROM "
                   f"{lake.ref('bronze.sales_raw')} WHERE batch_id = 'fix-prices')")
    with pytest.raises(incidents.NotReady, match="stay quarantined"):
        incidents.preview(lake, iid, "ayesha")


def test_dismissed_incident_lifts_the_quarantine_and_stays_closed(lake, by_kind):
    iid = by_kind["BAD_VALUE"]
    incidents.preview(lake, iid, "ayesha")
    incidents.approve(lake, iid, "bilal")
    with pytest.raises(incidents.NotReady, match="reason"):
        incidents.dismiss(lake, iid, "bilal", "  ")
    incidents.dismiss(lake, iid, "bilal", "Clearance pricing, confirmed by the store")
    assert incidents.serving(lake, "gold.daily_store").where("k = '2026-03-25|7'").first().trust == "OK"
    with pytest.raises(incidents.NotReady, match="dismissed"):
        incidents.heal(lake, iid, "ayesha")
    lake.spark.sql(f"DELETE FROM {lake.ref('control.checked_runs')}")       # force a full check
    assert incidents.detect(lake) == []
