"""Work out what a change would do, without doing it."""
from dataclasses import dataclass

from pyspark.sql import functions as F

from .model import DERIVED, compute_derived, compute_silver, project_keys


@dataclass
class Plan:
    keys: dict       # table -> affected keys
    new: dict        # table -> recomputed rows for those keys

    def changes(self, lake, table):
        """Rows whose values would differ, as old and new structs."""
        cols = [c for c in self.new[table].columns if c != "k"]
        old = lake.read(table).join(self.keys[table], "k", "left_semi").select("k", F.struct(*cols).alias("old"))
        new = self.new[table].select("k", F.struct(*cols).alias("new"))
        return old.join(new, "k", "full_outer").where("NOT (old <=> new)")

    def fingerprint(self, lake):
        """Identity of what is being approved. It covers Silver only: Gold totals move with normal traffic,
        and approvals should not expire because an unrelated sale arrived."""
        r = self.changes(lake, "silver.sales").agg(
            F.count("*"), F.coalesce(F.bit_xor(F.xxhash64("k", "old", "new")), F.lit(0))).first()
        return f"{r[0]}-{r[1] & (2**64 - 1):016x}"


def build_plan(lake, ids, batches, decisions) -> Plan:
    """Every affected key in every table, and the rows those keys should hold."""
    if lake.caches:
        lake.spark.catalog.clearCache()

    def pin(df):
        # Each step reads the one before it several times, so without a cache the work multiplies.
        return df.cache() if lake.caches else df

    ids = pin(ids.select("k").distinct())
    live = lake.read("silver.sales").drop("run_id")
    new = pin(compute_silver(lake, batches, decisions, ids))
    keys, rows = {"silver.sales": ids}, {"silver.sales": new}
    before = {"silver.sales": live.join(ids, "k", "left_semi")}
    after = {"silver.sales": live.join(ids, "k", "left_anti").unionByName(new)}
    for node in DERIVED:
        # Both images matter. If a repair moves a sale to another day, the old day must shrink too.
        touched = before[node.parent].unionByName(rows[node.parent].select(before[node.parent].columns))
        k = pin(project_keys(lake, node, touched))
        current = lake.read(node.name).drop("run_id")
        keys[node.name] = k
        rows[node.name] = pin(compute_derived(lake, node, after[node.parent], k).select(current.columns))
        before[node.name] = current.join(k, "k", "left_semi")
        after[node.name] = current.join(k, "k", "left_anti").unionByName(rows[node.name])
    return Plan(keys, rows)
