"""Synthetic sales with known ground truth.

The truth is computed here in plain Python and shares no code with the pipeline, so a bug in the
Spark transforms cannot hide by appearing on both sides of the comparison.
"""
import json
import random
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

CITIES = ["Karachi", "Lahore", "Islamabad", "Multan", "Peshawar", "Quetta"]
CATEGORIES = ["Grocery", "Electronics", "Clothing", "Pharmacy", "Home"]
START = date(2026, 3, 20)


class World:
    def __init__(self, seed=7, stores=20, days=20, sales_per_day=60, products=40):
        self.rng = random.Random(seed)
        self.stores = {s: CITIES[s % len(CITIES)] for s in range(1, stores + 1)}
        self.products = {p: (CATEGORIES[p % len(CATEGORIES)], self.rng.randint(5_000, 500_000))
                         for p in range(1, products + 1)}
        self.days = [START + timedelta(days=i) for i in range(days)]
        self.clean = [self._sale(s, d, i) for d in self.days for s in self.stores for i in range(sales_per_day)]

    def _sale(self, store, day, i):
        product = self.rng.choice(list(self.products))
        at = datetime(day.year, day.month, day.day, 9) + timedelta(seconds=self.rng.randint(0, 12 * 3600 - 1))
        return {"sale_id": f"{day:%Y%m%d}-{store:03d}-{i:06d}", "revision": 1, "store_id": store,
                "terminal_id": i % 4 + 1, "receipt_no": i, "line_no": 1, "product_id": product,
                "sale_ts": at.isoformat(sep=" "), "qty": self.rng.randint(1, 5),
                "unit_price": round(self.products[product][1] * self.rng.uniform(0.8, 1.0))}

    def select(self, store, day, hours):
        return [s for s in self.clean if s["store_id"] == store and s["sale_ts"][:10] == day.isoformat()
                and hours[0] <= int(s["sale_ts"][11:13]) < hours[1]]

    def dims(self):
        counts = defaultdict(int)
        for s in self.clean:
            counts[(s["store_id"], date.fromisoformat(s["sale_ts"][:10]))] += 1
        return {"dim.store": list(self.stores.items()),
                "dim.product": [(p, c, price) for p, (c, price) in self.products.items()],
                "dim.manifest": [(s, d, n) for (s, d), n in counts.items()]}

    def truth(self):
        """Expected Gold rows: table -> {key: (sales, qty, amount)}"""
        out = {t: defaultdict(lambda: [0, 0, 0]) for t in ("gold.daily_store", "gold.daily_city", "gold.monthly_category")}
        for s in self.clean:
            day, amount = s["sale_ts"][:10], s["qty"] * s["unit_price"]
            for table, key in (("gold.daily_store", f"{day}|{s['store_id']}"),
                               ("gold.daily_city", f"{day}|{self.stores[s['store_id']]}"),
                               ("gold.monthly_category", f"{day[:8]}01|{self.products[s['product_id']][0]}")):
                cell = out[table][key]
                cell[0] += 1
                cell[1] += s["qty"]
                cell[2] += amount
        return {t: {k: tuple(v) for k, v in cells.items()} for t, cells in out.items()}


def write_batch(landing, batch_id, rows, batch_type="normal"):
    landing = Path(landing)
    landing.mkdir(parents=True, exist_ok=True)
    text = "".join(json.dumps({**r, "batch_id": batch_id, "batch_type": batch_type}) + "\n" for r in rows)
    target = landing / f"{batch_id}.json"
    if str(landing).startswith("/Volumes/"):
        target.write_text(text)         # object storage: the file appears only once it is complete
        return
    # Rename into place so the stream never sees a half-written file.
    tmp = landing / f".{batch_id}.tmp"
    tmp.write_text(text)
    tmp.rename(target)


def faulty_feed(world, landing):
    """Land everything with three faults injected. Returns the repair rows the source would later send."""
    d = world.days
    bad = world.select(7, d[5], (10, 14))          # price sent with two extra zeros
    dup = world.select(3, d[8], (9, 13))           # replayed under fresh sale_ids
    lost = world.select(12, d[14], (14, 18))       # never sent
    bad_ids, lost_ids = {s["sale_id"] for s in bad}, {s["sale_id"] for s in lost}
    feed = [{**s, "unit_price": s["unit_price"] * 100} if s["sale_id"] in bad_ids else s
            for s in world.clean if s["sale_id"] not in lost_ids]
    half = len(feed) // 2
    write_batch(landing, "load-001", feed[:half])
    write_batch(landing, "load-002", feed[half:])
    write_batch(landing, "load-003", [{**s, "sale_id": s["sale_id"][:13] + f"9{i:05d}"} for i, s in enumerate(dup)])
    return {"fix-prices": [{**s, "revision": 2} for s in bad], "resend-lost": lost}


def diff_truth(lake, world):
    """Keys where Gold disagrees with the independently computed truth."""
    out = {}
    for table, want in world.truth().items():
        got = {r.k: (r.sales, r.qty, r.amount) for r in lake.read(table).collect()}
        out[table] = sum(1 for k in want.keys() | got.keys() if want.get(k) != got.get(k))
    return out
