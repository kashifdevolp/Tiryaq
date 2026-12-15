"""Two writers must never both win."""
import threading
import time

import pytest
from pyspark.sql import functions as F

from tiryaq.storage import Fenced, Lake, Lease, LeaseHeld

GOLD, ROW = "gold.daily_store", "k = '2026-03-22|1'"


def amount(lake):
    return lake.read(GOLD).where(ROW).first().amount


def test_second_writer_is_refused_while_the_lease_is_live(lake):
    with Lease(lake), pytest.raises(LeaseHeld):
        Lease(lake).acquire()


@pytest.mark.parametrize("how", ["append", "replace"])
def test_zombie_write_after_takeover_changes_nothing(lake, how):
    start, rows = amount(lake), lake.read(GOLD).count()
    bumped = lake.read(GOLD).where(ROW).withColumn("amount", F.col("amount") + 1)
    zombie = Lease(lake).acquire()
    Lease(lake, takeover=True).acquire()         # has not written any data yet, only the barrier
    with pytest.raises(Fenced):
        zombie.append(GOLD, bumped) if how == "append" else zombie.replace(GOLD, bumped, ROW)
    assert (amount(lake), lake.read(GOLD).count()) == (start, rows)


def test_replace_changes_only_the_rows_it_names(lake):
    start, rows = amount(lake), lake.read(GOLD).count()
    with Lease(lake) as lease:
        lease.replace(GOLD, lake.read(GOLD).where(ROW).withColumn("amount", F.col("amount") + 1), ROW)
    assert (amount(lake), lake.read(GOLD).count()) == (start + 1, rows)


def test_expired_lease_can_be_taken(lake):
    Lease(lake, ttl=0).acquire()
    time.sleep(0.01)
    assert Lease(lake).acquire().epoch >= 2


def test_racing_for_the_lease_has_one_winner(lake):
    results, gate = [], threading.Barrier(4)

    def go():
        mine = Lake(lake.spark.newSession(), root=lake.root)
        gate.wait()
        try:
            results.append(Lease(mine).acquire().epoch)
        except LeaseHeld:
            results.append(None)
    threads = [threading.Thread(target=go) for _ in range(4)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(results) == 4
    assert sum(r is not None for r in results) == 1
