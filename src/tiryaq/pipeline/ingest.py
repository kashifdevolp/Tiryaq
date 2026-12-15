"""Sources to Bronze. Nothing is dropped here: a line that cannot be parsed is stored as malformed."""
import uuid
from pathlib import Path

from pyspark.sql import functions as F

from ..storage.schemas import LANDING
from . import faults


def _stamp(df):
    return (df.withColumn("origin_date", F.coalesce(F.substring("sale_id", 1, 8), F.lit("unknown")))
        .withColumn("ingested_at", F.current_timestamp()))


def ingest_files(lake, landing, checkpoint):
    """Stream landed files into Bronze. The checkpoint and Delta sink make reruns harmless."""
    stream = _stamp(lake.spark.readStream.schema(LANDING)
        .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "malformed")
        .json(str(landing)))
    writer = (stream.writeStream.format("delta").option("checkpointLocation", str(checkpoint))
        .partitionBy("origin_date").trigger(availableNow=True))
    query = writer.toTable(lake.ref("bronze.sales_raw")) if lake.catalog else writer.start(lake.path("bronze.sales_raw"))
    query.awaitTermination()


def ingest_kafka(lake, servers, topic, checkpoint):
    """Stream a Kafka topic into Bronze.

    A producer's batch can be split across polls, and `load` treats a batch as complete once seen.
    So each poll becomes its own batch, named after the stream and poll number. A retried poll gets
    the same name and is skipped by Delta."""
    checkpoint = Path(checkpoint)
    checkpoint.mkdir(parents=True, exist_ok=True)
    marker = checkpoint.parent / f"{checkpoint.name}.stream-id"
    if not marker.exists():
        marker.write_text(uuid.uuid4().hex[:8])      # a new checkpoint restarts at poll 0, so it needs a new name
    stream_id = marker.read_text()

    def write(df, poll):
        out = df.withColumn("batch_id", F.lit(f"kafka-{stream_id}-{poll:08d}"))
        lake.write("bronze.sales_raw", _stamp(out), txnAppId=f"kafka-{stream_id}", txnVersion=poll)
        faults.crashpoint("kafka-written")

    raw = (lake.spark.readStream.format("kafka").option("kafka.bootstrap.servers", servers)
        .option("subscribe", topic).option("startingOffsets", "earliest").option("failOnDataLoss", "true").load())
    parsed = raw.select(F.from_json(F.col("value").cast("string"), LANDING,
                                    {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "malformed"}).alias("r")).select("r.*")
    (parsed.writeStream.foreachBatch(write).option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True).start().awaitTermination())


def publish(spark, landing, servers, topic):
    """Send landed files to Kafka, keyed by sale so that revisions stay in order."""
    lines = spark.read.text(str(landing))
    (lines.select(F.get_json_object("value", "$.sale_id").alias("key"), "value").write.format("kafka")
        .option("kafka.bootstrap.servers", servers).option("topic", topic).save())
