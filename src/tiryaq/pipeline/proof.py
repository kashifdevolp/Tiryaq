"""Check the live tables against a full rebuild from Bronze."""
from . import runs
from .model import rebuild


def prove(lake):
    """Rows that differ, per table. All zero means the incremental path gave the same answer as the full one.

    Both sides use the same transforms, so this does not catch a wrong transform. The synthetic
    generator computes its answer without Spark for that purpose."""
    out = {}
    for table, want in rebuild(lake, runs.processed_batches(lake), runs.active_decisions(lake)):
        live = lake.read(table).drop("run_id")
        want = want.select(live.columns)
        out[table] = live.exceptAll(want).count() + want.exceptAll(live).count()
    return out
