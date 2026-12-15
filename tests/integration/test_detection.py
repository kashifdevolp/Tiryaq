"""Detection reads only what changed, and must still miss nothing."""
from conftest import fix, land

from tiryaq import incidents, pipeline, quality
from tiryaq.storage import Lease


def load(lake):
    with Lease(lake) as lease:
        return pipeline.load(lake, lease)


def sale(world, day, n, **changes):
    base = world.select(5, world.days[day], (0, 24))[0]
    return {**base, "sale_id": f"{base['sale_id'][:13]}8{n:05d}", "receipt_no": 80_000 + n, **changes}


def test_a_price_five_times_too_high_is_caught(lake, world):
    good = sale(world, 3, 1)
    bad = sale(world, 3, 2, unit_price=good["unit_price"] * 5)
    land(lake, "late", [good, bad])
    load(lake)
    (iid,) = incidents.detect(lake)
    assert [r.k for r in incidents.incident_ids(lake, iid).collect()] == [bad["sale_id"]]


def test_one_bad_batch_cannot_teach_the_profile_to_accept_it(lake, world):
    price = world.products[1][1]
    land(lake, "late", [sale(world, 3, n, product_id=1, unit_price=price * 6) for n in range(40)])
    load(lake)
    lake.spark.sql(f"DELETE FROM {lake.ref('control.price_profile')}")
    (iid,) = incidents.detect(lake)
    assert incidents.incident_ids(lake, iid).count() == 40


def test_only_changed_days_are_in_scope(lake, world):
    land(lake, "late", [sale(world, 3, 1)])
    run_id = load(lake)
    scope = quality.touched_days(lake, lake.spark.createDataFrame([(run_id,)], "run_id STRING"))
    assert [(r.sale_date, r.store_id) for r in scope.collect()] == [(world.days[3], 5)]


def test_more_bad_rows_on_a_day_with_an_open_incident_get_their_own(lake, world, by_kind):
    base = world.select(7, world.days[5], (0, 24))[0]
    bad = {**base, "sale_id": "20260325-007-800001", "receipt_no": 80_001, "unit_price": base["unit_price"] * 100}
    land(lake, "late", [bad])
    load(lake)
    (iid,) = incidents.detect(lake)
    assert iid != by_kind["BAD_VALUE"]
    assert [r.k for r in incidents.incident_ids(lake, iid).collect()] == [bad["sale_id"]]


def test_crash_before_marking_runs_repeats_the_check_without_duplicates(lake, world, monkeypatch):
    land(lake, "late", [sale(world, 3, 1, unit_price=world.products[1][1] * 90, product_id=1)])
    load(lake)
    before, rows = lake.read("control.checked_runs").count(), lake.rows

    def rows_without_marking(name, values):
        if name == "control.checked_runs":
            raise RuntimeError("crash")
        rows(name, values)
    monkeypatch.setattr(lake, "rows", rows_without_marking)
    try:
        incidents.detect(lake)
    except RuntimeError:
        pass
    monkeypatch.undo()
    assert lake.read("control.checked_runs").count() == before
    assert incidents.detect(lake) == []
    assert lake.read("control.checked_runs").count() == before + 1


def test_a_gap_is_reported_again_only_if_it_changes(lake, by_kind):
    incidents.dismiss(lake, by_kind["MISSING"], "bilal", "Store closed early")
    assert incidents.detect(lake) == []
    lake.spark.sql(f"UPDATE {lake.ref('dim.manifest')} SET expected_lines = expected_lines + 1 "
                   "WHERE store_id = 12 AND sale_date = '2026-04-03'")
    assert len(incidents.detect(lake)) == 1


def test_heals_are_checked_too(lake, by_kind):
    for iid in by_kind.values():
        fix(lake, iid)
    assert incidents.detect(lake) == []
    done = lake.read("control.runs").where("status = 'DONE'").select("run_id").distinct().count()
    assert lake.read("control.checked_runs").count() == done
