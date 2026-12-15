"""Single-writer lease with fencing.

A lease alone is not safe: a paused process can wake after its lease expired and keep writing.
So each lease carries an increasing epoch, and every write presents it as a Delta transaction
version. Delta skips a version it has already passed, and rejects a concurrent one.

The version travels as a DataFrameWriter option. The equivalent session settings would also cover
SQL MERGE, but Databricks serverless does not allow them to be set.
"""
import time
import uuid

WRITES_PER_EPOCH = 1000
FENCED = ("silver.sales", "gold.daily_store", "gold.daily_city", "gold.monthly_category", "control.runs")
APP = "tiryaq"


class LeaseHeld(RuntimeError):
    """Someone else is writing."""


class Fenced(RuntimeError):
    """This writer lost its lease. Its last write had no effect."""


def _concurrent(error):
    return "concurrent" in str(error).lower()


class Lease:
    def __init__(self, lake, ttl=900, takeover=False, tables=FENCED):
        self.lake, self.ttl, self.takeover, self.tables = lake, ttl, takeover, tables
        self.holder, self.epoch, self.n = uuid.uuid4().hex, None, 0

    def _row(self):
        return self.lake.read("control.lease").first()

    def acquire(self):
        row = self._row()
        if row.holder and row.expires_at > time.time() and not self.takeover:
            raise LeaseHeld(f"held by {row.holder[:8]} at epoch {row.epoch}")
        try:
            self.lake.spark.sql(f"""UPDATE {self.lake.ref('control.lease')}
                SET holder = '{self.holder}', epoch = epoch + 1, expires_at = {time.time() + self.ttl}D
                WHERE epoch = {row.epoch}""")
        except Exception as e:
            if _concurrent(e):
                raise LeaseHeld("lost the race for the lease") from e
            raise
        row = self._row()
        if row.holder != self.holder:
            raise LeaseHeld("lost the race for the lease")
        self.epoch = row.epoch
        # Barrier: advance every table to this epoch before reading any of them, so a previous
        # holder cannot commit after we have taken our inputs.
        for name in self.tables:
            self.append(name, self.lake.frame(name, []))
        return self

    def check(self):
        row = self._row()
        if row.holder != self.holder or row.epoch != self.epoch:
            raise Fenced(f"epoch {self.epoch} was superseded by epoch {row.epoch}")

    def _write(self, name, df, mode, **options):
        """A stale write is skipped without an error, hence the check afterwards."""
        self.n += 1
        if self.n >= WRITES_PER_EPOCH:
            raise RuntimeError("too many writes under one lease")
        try:
            self.lake.write(name, df, mode, txnAppId=APP, txnVersion=self.epoch * WRITES_PER_EPOCH + self.n, **options)
        except Exception as e:
            if _concurrent(e):
                raise Fenced(f"epoch {self.epoch} lost to a concurrent writer") from e
            raise
        self.check()

    def append(self, name, df):
        self._write(name, df, "append")

    def replace(self, name, df, where):
        """Swap every row matching `where` for `df`, in one commit."""
        self._write(name, df, "overwrite", replaceWhere=where)

    def release(self):
        self.lake.spark.sql(f"""UPDATE {self.lake.ref('control.lease')} SET holder = NULL
            WHERE holder = '{self.holder}' AND epoch = {self.epoch}""")

    def __enter__(self):
        return self.acquire()

    def __exit__(self, kind, exc, tb):
        # After Fenced or a crash the lease is not ours to give back.
        if kind is None or (issubclass(kind, Exception) and not issubclass(kind, Fenced)):
            self.release()
