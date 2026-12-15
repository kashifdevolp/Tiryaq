"""Command line. Run `tiryaq demo` first."""
import argparse
import getpass
import shutil
import sys
import time
from pathlib import Path

from . import incidents, notify, pipeline
from .app import auth
from .platforms.local import local_spark
from .storage import Fenced, Lake, Lease, LeaseHeld
from .synthetic import generator, story


def run_ingest(lake, data, kafka=None, topic="sales"):
    if kafka:
        pipeline.ingest_kafka(lake, kafka, topic, data / "checkpoints/kafka")
        with Lease(lake) as lease:
            return pipeline.load(lake, lease)
    return story.ingest_and_load(lake, data)


def run_detect(lake):
    opened = incidents.detect(lake)
    print("opened:", opened or "none")
    print("slack:", notify.incidents_opened(lake, opened))


def watch(lake, a):
    """Ingest and detect forever. Healing is left to people."""
    while True:
        try:
            print(time.strftime("%H:%M:%S"), "run:", run_ingest(lake, a.data, a.kafka, a.topic) or "nothing new to load", flush=True)
            run_detect(lake)
        except LeaseHeld as e:
            print(f"skipped this round: {e}", flush=True)
        time.sleep(a.every)


def setup(spark, data, world):
    lake = Lake(spark, root=data / "lake")
    lake.create()
    story.seed_dimensions(lake, world)
    return lake


def demo(spark, data):
    if data.exists():
        # Only ever delete a folder this tool created.
        if not (data / ".tiryaq").exists():
            sys.exit(f"{data} exists and was not created by tiryaq. Choose another --data folder.")
        shutil.rmtree(data)
    data.mkdir(parents=True)
    (data / ".tiryaq").touch()
    return 0 if story.tell(Lake(spark, root=data / "lake"), data, generator.World()) else 1


def main(argv=None):
    p = argparse.ArgumentParser(prog="tiryaq", description="Trace, heal and prove bad data repairs")
    p.add_argument("--data", type=Path, default=Path("data/demo"))
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("demo", "detect", "incidents", "prove"):
        sub.add_parser(name)
    for name in ("seed", "publish", "ingest"):
        c = sub.add_parser(name)
        c.add_argument("--kafka", required=name == "publish", metavar="HOST:PORT")
        c.add_argument("--topic", default="sales")
        if name == "seed":
            c.add_argument("--repairs", action="store_true", help="land the repair rows as well")
            c.add_argument("--stores", type=int, default=20)
            c.add_argument("--days", type=int, default=20)
            c.add_argument("--sales", type=int, default=60, help="sales per store per day")
    w = sub.add_parser("watch", help="ingest and detect on a schedule")
    w.add_argument("--every", type=int, default=60, metavar="SECONDS")
    w.add_argument("--kafka", metavar="HOST:PORT")
    w.add_argument("--topic", default="sales")
    v = sub.add_parser("serve", help="web app and API")
    v.add_argument("--live", action="store_true", help="run a simulated shop feed through the pipeline")
    v.add_argument("--port", type=int, default=8000)
    v.add_argument("--users", type=Path, default=Path("data/users.json"))
    u = sub.add_parser("user", help="dashboard accounts")
    u.add_argument("action", choices=["add"])
    u.add_argument("name")
    u.add_argument("--role", choices=list(auth.ROLES), required=True)
    u.add_argument("--file", type=Path, default=Path("data/users.json"))
    for name in ("trace", "preview", "approve", "dismiss", "heal"):
        c = sub.add_parser(name)
        c.add_argument("--incident", required=True)
        if name != "trace":
            c.add_argument("--as", dest="actor", required=True, help="who is doing this")
        if name == "dismiss":
            c.add_argument("--reason", required=True, help="why the data is right")
        if name == "heal":
            c.add_argument("--takeover", action="store_true", help="take the lease from a crashed run")
    b = sub.add_parser("bench")
    b.add_argument("--rows", type=int, default=2_000_000)
    b.add_argument("--repeat", type=int, default=3)
    a = p.parse_args(argv)

    if a.cmd == "user":
        try:
            auth.Users(a.file).put(a.name, a.role, getpass.getpass("Password: "))
        except ValueError as e:
            sys.exit(f"refused: {e}")
        print(f"saved {a.name} as {a.role}")
        return 0
    if a.cmd == "seed" and (a.stores < 12 or a.days < 15):
        sys.exit("the built-in faults need at least 12 stores and 15 days")
    if a.cmd == "bench":
        from .synthetic.bench import bench
        return bench(local_spark(memory="6g"), a.data, a.rows, a.repeat)
    if a.cmd not in ("demo", "seed") and not (a.data / "lake").exists():
        sys.exit(f"nothing at {a.data}. Run `tiryaq demo` first.")
    spark = local_spark(kafka=bool(getattr(a, "kafka", None)))
    started = time.time()
    if a.cmd == "demo":
        code = demo(spark, a.data)
        print(f"({time.time() - started:.0f} s)")
        return code
    lake = Lake(spark, root=a.data / "lake")
    if a.cmd != "seed":
        lake.create()                            # adds tables introduced since this lake was made
    try:
        if a.cmd == "seed":
            world = generator.World(stores=a.stores, days=a.days, sales_per_day=a.sales)
            setup(spark, a.data, world)
            (a.data / ".tiryaq").touch()
            repairs = generator.faulty_feed(world, a.data / "landing")
            if a.repairs:
                for batch, rows in repairs.items():
                    generator.write_batch(a.data / "landing", batch, rows, "repair")
            print(f"landed files in {a.data / 'landing'}")
        elif a.cmd == "publish":
            pipeline.publish(spark, a.data / "landing", a.kafka, a.topic)
            print("published to", a.topic)
        elif a.cmd == "ingest":
            print("run:", run_ingest(lake, a.data, a.kafka, a.topic) or "nothing new to load")
        elif a.cmd == "detect":
            run_detect(lake)
        elif a.cmd == "serve":
            from .app.api import serve
            print(f"Tiryaq is starting at http://127.0.0.1:{a.port}", flush=True)
            serve(spark, a.data, a.users, a.port, Path(__file__).parents[2] / "frontend/dist", a.live)
        elif a.cmd == "watch":
            watch(lake, a)
        elif a.cmd == "incidents":
            story.print_incidents(lake)
        elif a.cmd == "trace":
            incidents.get(lake, a.incident)
            story.print_trace(lake, a.incident)
        elif a.cmd == "preview":
            story.print_preview(lake, a.incident, a.actor)
        elif a.cmd == "approve":
            print("approved plan", incidents.approve(lake, a.incident, a.actor))
        elif a.cmd == "dismiss":
            incidents.dismiss(lake, a.incident, a.actor, a.reason)
            print("dismissed", a.incident)
        elif a.cmd == "heal":
            run_id, resumed = incidents.heal(lake, a.incident, a.actor, a.takeover)
            print("healed by", run_id, f"(resumed after a crash: {resumed})" if resumed else "")
        elif a.cmd == "prove":
            return 0 if story.print_proof(lake) else 1
    except (incidents.NotReady, PermissionError, KeyError, LeaseHeld, Fenced) as e:
        sys.exit(f"refused: {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
