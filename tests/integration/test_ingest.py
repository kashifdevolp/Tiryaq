from tiryaq import incidents, pipeline
from tiryaq.cli import run_ingest, setup
from tiryaq.synthetic import generator


def test_stream_restart_adds_nothing_and_malformed_lines_surface_as_missing(spark, tmp_path):
    world = generator.World(stores=2, days=1, sales_per_day=5, products=4)
    lake = setup(spark, tmp_path, world)
    generator.write_batch(tmp_path / "landing", "load-001", world.clean[:-1])
    with open(tmp_path / "landing/load-001.json", "a") as f:
        f.write('{"sale_id": "20260320-002-0000\n')
    run_ingest(lake, tmp_path)
    assert run_ingest(lake, tmp_path) is None
    raw = lake.read("bronze.sales_raw")
    assert raw.count() == 10
    assert raw.where("malformed IS NOT NULL").count() == 1
    assert lake.read("silver.sales").count() == 9
    incidents.detect(lake)
    assert [(r.kind, r.store_id) for r in incidents.listing(lake).collect()] == [("MISSING", 2)]
    assert not any(pipeline.prove(lake).values())
