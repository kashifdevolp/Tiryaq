"""A simulated shop feed that runs through the real pipeline.

Sales are generated, but everything after that is genuine: files land, Spark streams them into
Bronze, the tables are updated under the lease, and detection runs on the result."""
import random
import threading
import time
import traceback
from collections import deque
from datetime import UTC, datetime

from pyspark.sql import functions as F

from .. import incidents, notify, pipeline
from ..storage import Lease, LeaseHeld
from ..synthetic import generator

COMPACT_EVERY = 20


class LiveFeed:
    def __init__(self, service, data, per_second=6):
        self.service, self.data, self.per_second = service, data, per_second
        self.stores = {}
        self.rng = random.Random()
        self.lock = threading.Lock()
        self.events = deque(maxlen=400)
        self.waiting, self.repair = [], []
        self.history = deque(maxlen=40)          # one point per finished cycle, for the dashboard cards
        self.seq = self.arrived = self.cycles = 0
        self.processed_seq = 0
        self.stage, self.last_cycle_s, self.last_error = "idle", None, None
        self.bad_next = False
        self.busy = False

    def start(self):
        lake = self.service.lake
        self.stores = {r.store_id: r.city for r in lake.read("dim.store").collect()}
        self.products = {r.product_id: (r.category, r.list_price) for r in lake.read("dim.product").collect()}
        threading.Thread(target=self._produce, daemon=True).start()
        threading.Thread(target=self._schedule, daemon=True).start()

    # ---------- the shops ----------

    def _sale(self, store=None, bad=False):
        now = datetime.now(UTC)
        store = store or self.rng.choice(list(self.stores))
        product = self.rng.choice(list(self.products))
        category, listed = self.products[product]
        self.seq += 1
        number = int(now.timestamp() * 1000) * 100 + self.seq % 100     # stays unique across restarts
        price = round(listed * self.rng.uniform(0.8, 1.0))
        row = {"sale_id": f"{now:%Y%m%d}-{store:03d}-{number}", "revision": 1, "store_id": store, "terminal_id": 1,
               "receipt_no": number, "line_no": 1, "product_id": product, "sale_ts": f"{now:%Y-%m-%d %H:%M:%S}",
               "qty": self.rng.randint(1, 5), "unit_price": price * 100 if bad else price}
        if bad:
            self.repair.append({**row, "revision": 2, "unit_price": price})
        self.waiting.append(row)
        self.arrived += 1
        self.events.append({"seq": self.seq, "at": now, "sale_id": row["sale_id"], "store": store, "city": self.stores[store],
                            "category": category, "amount": row["qty"] * row["unit_price"] / 100})

    def _produce(self):
        while not self.service.stop.is_set():
            with self.lock:
                if self.bad_next:
                    self.bad_next = False
                    today = datetime.now(UTC).date()
                    taken = {i["store_id"] for i in self.service.snapshot["incidents"]
                             if i["sale_date"] == today and i["state"] not in incidents.CLOSED}
                    free = [s for s in self.stores if s not in taken] or list(self.stores)
                    store = self.rng.choice(free)
                    for _ in range(12):
                        self._sale(store, bad=True)
                self._sale()
            self.service.stop.wait(self.rng.expovariate(self.per_second))

    # ---------- the pipeline ----------

    def _schedule(self):
        while not self.service.stop.wait(1):
            # People come first: a cycle only starts when nobody's job is waiting.
            if self.service.snapshot and not self.busy and not self.service.pending():
                self.busy = True
                self.service.writer.submit(self._cycle)

    def _cycle(self):
        lake, started = self.service.lake, time.perf_counter()
        try:
            with self.lock:
                rows, self.waiting = self.waiting, []
                repair, self.repair = self.repair, []
                upto = self.seq
            stamp = int(time.time() * 1000)
            self.stage = "landing"
            if rows:
                generator.write_batch(self.data / "landing", f"live-{stamp}", rows)
            if repair:
                generator.write_batch(self.data / "landing", f"live-fix-{stamp}", repair, "repair")
            self.stage = "bronze"
            pipeline.ingest_files(lake, self.data / "landing", self.data / "checkpoints/bronze")
            self.stage = "tables"
            with Lease(lake) as lease:
                pipeline.load(lake, lease)
            self.stage = "checking"
            notify.incidents_opened(lake, incidents.detect(lake))
            self.cycles += 1
            if self.cycles % COMPACT_EVERY == 0:
                self.stage = "tidying"
                lake.optimize()
            self.service.refresh()
            self.processed_seq, self.last_error = upto, None
            self.last_cycle_s = round(time.perf_counter() - started, 1)
            self._remember()
        except LeaseHeld:
            self.last_error = "Another writer holds the lease. Waiting for it."
        except Exception:
            traceback.print_exc()
            self.last_error = "The last cycle failed. Details are in the server log."
        finally:
            self.stage, self.busy = "idle", False

    def _remember(self):
        snap, today = self.service.snapshot, datetime.now(UTC).date()
        ok, total = map(sum, zip(*snap["trust"].values(), strict=True))
        active = self.service.lake.read("gold.daily_store").where(F.col("sale_date") == F.lit(today)).count()
        self.history.append({"sales": sum(d["sales"] for d in snap["daily"] if d["sale_date"] == today),
                             "rows": snap["tables"][0]["rows"], "stores": active, "cycle_s": self.last_cycle_s,
                             "quarantined": total - ok, "trusted": 100 * ok / total})

    def state(self, after):
        with self.lock:
            return {"events": [e for e in self.events if e["seq"] > after][-120:], "seq": self.seq, "processed_seq": self.processed_seq,
                    "arrived": self.arrived, "waiting": self.seq - self.processed_seq, "stage": self.stage,
                    "cycles": self.cycles, "store_count": len(self.stores), "history": list(self.history), "last_cycle_s": self.last_cycle_s, "error": self.last_error}
