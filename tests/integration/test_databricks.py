"""The Databricks entry point against a catalog of named tables, the way Unity Catalog is addressed.
This is not Databricks. It checks everything that does not need the real service."""
from tiryaq.platforms import databricks


def test_job_steps_in_order(spark, tmp_path, capsys):
    def step(name):
        databricks.run(spark, name, "spark_catalog", "job_", str(tmp_path))
        return capsys.readouterr().out
    step("setup")
    step("sample-data")
    assert "fencing works" in step("fence-check")
    assert "run: bootstrap-" in step("load")
    assert step("detect").count("OPEN") == 3
    assert step("detect").startswith("opened: none")
    assert "rebuild: 0" in step("prove")
    step("optimize")
    assert "nothing new" in step("load")
