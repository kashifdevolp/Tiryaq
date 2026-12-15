"""Physical access to the tables. Every table name goes through Lake.ref()."""
from pathlib import Path

from pyspark.sql import functions as F

from .schemas import TABLES


class Lake:
    """Local: `root` is a folder. Databricks: `catalog` is a Unity Catalog catalog, and the schemas in it
    are named with `prefix` so that they cannot collide with anyone else's bronze or gold."""

    def __init__(self, spark, root=None, catalog=None, prefix="tiryaq_"):
        if bool(root) == bool(catalog):
            raise ValueError("give either root or catalog")
        self.spark, self.catalog, self.prefix = spark, catalog, prefix
        self.root = Path(root).resolve() if root else None
        # Spark Connect, which Databricks serverless always uses, has no dependable cache.
        self.caches = not type(spark).__module__.startswith("pyspark.sql.connect")

    def schema_ref(self, schema):
        return f"{self.catalog}.{self.prefix}{schema}"

    def ref(self, name):
        if self.catalog:
            schema, table = name.split(".")
            return f"{self.schema_ref(schema)}.{table}"
        return f"delta.`{self.path(name)}`"

    def path(self, name):
        return f"{self.root}/{name.replace('.', '/')}"

    def read(self, name):
        return self.spark.sql(f"SELECT * FROM {self.ref(name)}")

    def write(self, name, df, mode="append", **options):
        """One atomic commit. Columns are matched by name and cast to the table's types."""
        fields = self.read(name).schema.fields
        out = df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in fields])
        writer = out.write.format("delta").mode(mode).options(**options)
        if self.catalog:
            writer.saveAsTable(self.ref(name))
        else:
            writer.save(self.path(name))

    def append(self, name, df):
        self.write(name, df)

    def frame(self, name, rows):
        """Literal rows, given as tuples in column order."""
        return self.spark.createDataFrame(rows, self.read(name).schema)

    def rows(self, name, rows):
        self.append(name, self.frame(name, rows))

    def create(self):
        """Create whatever does not exist yet. Safe to run on every start."""
        for schema in sorted({name.split(".")[0] for name in TABLES}) if self.catalog else ():
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.schema_ref(schema)}")
        for name, (cols, part) in TABLES.items():
            by = f"PARTITIONED BY ({part})" if part else ""
            self.spark.sql(f"CREATE TABLE IF NOT EXISTS {self.ref(name)} ({cols}) USING delta {by}")
        if self.read("control.lease").isEmpty():
            self.rows("control.lease", [("pipeline", None, 0, 0.0)])

    def optimize(self, names=None):
        for name in names or TABLES:
            self.spark.sql(f"OPTIMIZE {self.ref(name)}")
