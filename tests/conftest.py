import shutil

import pytest

from tiryaq import incidents
from tiryaq.cli import run_ingest, setup
from tiryaq.pipeline import faults
from tiryaq.platforms.local import local_spark
from tiryaq.storage import Lake
from tiryaq.synthetic import generator


class Crash(BaseException):
    """Not an Exception, so nothing in the code under test can handle it or release the lease."""


@pytest.fixture(scope="session")
def spark():
    return local_spark("tests", shuffle=2, memory="2g")


@pytest.fixture(scope="session")
def world():
    return generator.World(stores=12, days=16, sales_per_day=12, products=10)


@pytest.fixture(scope="session")
def _base(spark, world, tmp_path_factory):
    """A lake with three open incidents whose repairs have arrived."""
    data = tmp_path_factory.mktemp("base")
    lake = setup(spark, data, world)
    repairs = generator.faulty_feed(world, data / "landing")
    run_ingest(lake, data)
    incidents.detect(lake)
    for batch, rows in repairs.items():
        generator.write_batch(data / "landing", batch, rows, "repair")
    run_ingest(lake, data)
    return data


@pytest.fixture
def lake(spark, _base, tmp_path):
    shutil.copytree(_base / "lake", tmp_path / "lake")
    return Lake(spark, root=tmp_path / "lake")


@pytest.fixture
def by_kind(lake):
    return {r.kind: r.incident_id for r in incidents.listing(lake).collect()}


@pytest.fixture
def crash_at(monkeypatch):
    def arm(point):
        def hook(name):
            if name == point:
                raise Crash(name)
        monkeypatch.setattr(faults, "crashpoint", hook)
    return arm


def land(lake, batch_id, rows, batch_type="normal"):
    """Put rows straight into Bronze, as the stream would."""
    from pyspark.sql import functions as F
    cols = ["sale_id", "revision", "store_id", "terminal_id", "receipt_no", "line_no", "product_id", "sale_ts",
            "qty", "unit_price"]
    schema = lake.read("bronze.sales_raw").select(*cols).schema
    df = lake.spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], schema)
    lake.append("bronze.sales_raw", df.withColumn("batch_id", F.lit(batch_id)).withColumn("batch_type", F.lit(batch_type))
        .withColumn("malformed", F.lit(None).cast("string")).withColumn("origin_date", F.substring("sale_id", 1, 8))
        .withColumn("ingested_at", F.current_timestamp()))


def fix(lake, incident_id, **kw):
    incidents.preview(lake, incident_id, "ayesha")
    incidents.approve(lake, incident_id, "bilal")
    return incidents.heal(lake, incident_id, "ayesha", **kw)
