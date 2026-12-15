"""Random histories with random crashes, checked against a plain Python model."""
import random
from collections import defaultdict

import pytest
from conftest import Crash, land

from tiryaq import pipeline
from tiryaq.storage import Lake, Lease
from tiryaq.synthetic import generator


@pytest.mark.parametrize("seed", range(4))
def test_random_history_matches_model(spark, tmp_path, crash_at, seed):
    rng = random.Random(seed)
    world = generator.World(seed=seed, stores=3, days=15, sales_per_day=3, products=4)
    lake = Lake(spark, root=tmp_path / "lake")
    lake.create()
    for name, rows in world.dims().items():
        lake.rows(name, rows)
    model, points = {}, ["logged", "started", *[f"applied:{t}" for t in pipeline.ORDER], None]
    for step in range(6):
        batch = rng.sample(world.clean, 20) if step else world.clean[:60]
        rows = []
        for s in batch:
            prev = model.get(s["sale_id"], {"revision": 0})
            kind = rng.choice(["new", "resend", "stale"]) if prev["revision"] else "new"
            if kind == "new":                    # new revision, possibly moved to another day and store
                r = {**s, "revision": prev["revision"] + 1, "qty": rng.randint(1, 9), "store_id": rng.randint(1, 3),
                     "sale_ts": f"{rng.choice(world.days)} 12:00:00"}
                model[s["sale_id"]] = r
            elif kind == "resend":
                r = prev
            else:                                # an older revision arriving late must lose
                r = {**prev, "revision": prev["revision"] - 1, "qty": 777}
            rows += [r] * rng.randint(1, 2)
        land(lake, f"b{step}", rows)
        crash_at(rng.choice(points))
        try:
            with Lease(lake, takeover=True) as lease:
                pipeline.load(lake, lease)
        except Crash:
            crash_at(None)
            with Lease(lake, takeover=True) as lease:
                pipeline.load(lake, lease)
    want = defaultdict(lambda: [0, 0, 0])
    for r in model.values():
        cell = want[f"{r['sale_ts'][:10]}|{r['store_id']}"]
        cell[0] += 1
        cell[1] += r["qty"]
        cell[2] += r["qty"] * r["unit_price"]
    got = {r.k: [r.sales, r.qty, r.amount] for r in lake.read("gold.daily_store").collect()}
    assert got == dict(want)
    assert not any(pipeline.prove(lake).values())
