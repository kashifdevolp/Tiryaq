"""Local Spark session. On Databricks the platform supplies `spark` and this module is not used."""
import os
import sys

KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def _use_bundled_java():
    """Spark 3.5 does not start on recent Java versions, so do not trust whichever one is installed."""
    import jdk4py
    os.environ["JAVA_HOME"] = str(jdk4py.JAVA_HOME)


def local_spark(app="tiryaq", shuffle=8, memory="4g", kafka=False):
    _use_bundled_java()
    os.environ["PYSPARK_PYTHON"] = sys.executable      # workers must match the driver
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    builder = (SparkSession.builder.master("local[*]").appName(app)
        .config("spark.driver.memory", memory)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", shuffle)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")       # the default on Databricks
        .config("spark.databricks.delta.snapshotPartitions", 2)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false"))
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA] if kafka else None).getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    return spark
