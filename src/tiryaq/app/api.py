"""HTTP API and web app.

Reads come from a snapshot held in memory, so pages are instant even though Spark is not.
Changes run as background jobs on one worker thread. Permissions are checked here, not in the browser.
"""
import os
import secrets
import threading
import time
import traceback
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .. import __version__, incidents, notify, pipeline
from ..storage import Fenced, Lake, LeaseHeld
from . import auth, report

SESSION_S = 8 * 3600
MAX_FAILS, LOCK_S = 5, 300
REFUSALS = (incidents.NotReady, PermissionError, KeyError, LeaseHeld, Fenced)
Action = Literal["detect", "preview", "approve", "dismiss", "heal", "prove"]


class Login(BaseModel):
    name: str = Field(max_length=64)
    password: str = Field(max_length=256)


class JobRequest(BaseModel):
    action: Action
    incident: str | None = Field(None, max_length=64)
    note: str | None = Field(None, max_length=500)


class NewUser(BaseModel):
    name: str = Field(max_length=64)
    role: str
    password: str = Field(max_length=256)


class Service:
    def __init__(self, lake, users, refresh_s=60):
        self.lake, self.users, self.refresh_s = lake, users, refresh_s
        self.sessions, self.fails = {}, {}
        self.jobs, self.previews = OrderedDict(), {}
        self.snapshot = None
        self.writer = ThreadPoolExecutor(1, "writer")
        self.reader = ThreadPoolExecutor(2, "reader")
        self.stop, self.refresh_lock = threading.Event(), threading.Lock()
        self.live = None

    def pending(self):
        return any(j["state"] in ("queued", "running") for j in list(self.jobs.values()))

    def refresh(self):
        with self.refresh_lock:
            rows = report.incident_list(self.lake)
            snap = {"incidents": rows, "traces": {r["incident_id"]: incidents.trace(self.lake, r["incident_id"]) for r in rows},
                    "edges": [["bronze.sales_raw", "silver.sales"], *[[d.parent, d.name] for d in pipeline.DERIVED]]}
            for name in ("timeline", "daily", "categories", "trust", "runs", "tables", "lease"):
                snap[name] = getattr(report, name)(self.lake)
            snap["stats"] = report.heal_stats(self.lake)
            snap["lease"]["busy"] = bool(snap["lease"]["holder"]) and snap["lease"]["expires_at"] > time.time()
            snap["updated_at"] = datetime.now(UTC)
            self.snapshot = snap

    def refresh_loop(self):
        while not self.stop.is_set():
            try:
                self.refresh()
            except Exception:
                traceback.print_exc()           # keep serving the last good snapshot
            self.stop.wait(self.refresh_s)

    def submit(self, user, action, incident, note=None):
        job = {"id": secrets.token_hex(6), "action": action, "incident": incident, "note": note, "user": user,
               "state": "queued", "message": None, "created_at": datetime.now(UTC), "finished_at": None}
        self.jobs[job["id"]] = job
        while len(self.jobs) > 200:
            self.jobs.popitem(last=False)
        self.writer.submit(self._run, job)
        return job

    def _run(self, job):
        job["state"] = "running"
        try:
            job["message"] = self._do(job["action"], job["incident"], job["user"], job["note"])
            self.refresh()                       # the page must show the result as soon as the job is done
            job["state"] = "done"
        except REFUSALS as e:
            job.update(state="refused", message=str(e).strip("'\""))
        except Exception:
            traceback.print_exc()
            job.update(state="failed", message="Unexpected error. Details are in the server log.")
        job["finished_at"] = datetime.now(UTC)

    def _do(self, action, iid, user, note):
        lake = self.lake
        if action == "detect":
            opened = incidents.detect(lake)
            notify.incidents_opened(lake, opened)
            return f"{len(opened)} new incidents opened"
        if action == "prove":
            diff = incidents.prove_all(lake, user)
            bad = sum(diff.values())
            if bad:
                raise incidents.NotReady(f"{bad} rows differ from a full rebuild: {diff}")
            return "Proven: 0 rows differ from a full rebuild"
        if action == "preview":
            plan, digest = incidents.preview(lake, iid, user)
            tables = {}
            for t in pipeline.ORDER:
                ch = plan.changes(lake, t)
                tables[t] = {"count": ch.count(), "rows": [
                    {"k": r.k, "old": r.old.amount / 100 if r.old else None, "new": r.new.amount / 100 if r.new else None}
                    for r in ch.orderBy("k").limit(50).collect()]}
            self.previews[iid] = {"plan": digest, "by": user, "tables": tables}
            return "Fix prepared. Someone else must approve it"
        if action == "approve":
            incidents.approve(lake, iid, user)
            return "Fix approved"
        if action == "dismiss":
            incidents.dismiss(lake, iid, user, note)
            return "Incident dismissed"
        run_id, _ = incidents.heal(lake, iid, user)
        return f"Healed by {run_id}"


def create_app(service, web=None):
    @asynccontextmanager
    async def lifespan(_):
        threading.Thread(target=service.refresh_loop, daemon=True).start()
        if service.live:
            service.live.start()
        yield
        service.stop.set()
        service.writer.shutdown(wait=True)       # let a heal finish rather than abandon it

    app = FastAPI(title="Tiryaq", version=__version__, lifespan=lifespan, docs_url=None, redoc_url=None)

    @app.middleware("http")
    async def headers(request: Request, call_next):
        # Browsers cannot add this header across sites without permission, which blocks forged requests.
        if request.method not in ("GET", "HEAD") and request.headers.get("x-tiryaq") != "1":
            return Response(status_code=403)
        r = await call_next(request)
        r.headers["Content-Security-Policy"] = "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'"
        r.headers["X-Content-Type-Options"] = "nosniff"
        r.headers["Referrer-Policy"] = "no-referrer"
        if request.url.path.startswith("/api"):
            r.headers["Cache-Control"] = "no-store"
        return r

    def me(request: Request):
        s = service.sessions.get(request.cookies.get("tiryaq", ""))
        role = service.users.role(s["name"]) if s and s["until"] > time.time() else None
        if not role:
            raise HTTPException(401, "Sign in first")
        return {"name": s["name"], "role": role, "can": sorted(auth.ROLES[role]),
                "min_password": auth.MIN_PASSWORD}

    def snapshot(_=Depends(me)):
        if service.snapshot is None:
            raise HTTPException(503, "The engine is starting")
        return service.snapshot

    def admin(user=Depends(me)):
        if not auth.can(user["role"], "users"):
            raise HTTPException(403, "Only an admin can manage users")
        return user

    @app.get("/healthz")
    def healthz():
        return {"ready": service.snapshot is not None}

    @app.post("/api/login")
    def login(body: Login, response: Response):
        count, since = service.fails.get(body.name, (0, 0.0))
        recent = time.time() - since < LOCK_S
        if count >= MAX_FAILS and recent:
            raise HTTPException(429, "Too many attempts. Try again in a few minutes")
        if not service.users.login(body.name, body.password):
            service.fails[body.name] = (count + 1 if recent else 1, time.time())
            raise HTTPException(401, "Wrong name or password")
        service.fails.pop(body.name, None)
        now = time.time()
        service.sessions = {k: v for k, v in service.sessions.items() if v["until"] > now}
        token = secrets.token_urlsafe(32)
        service.sessions[token] = {"name": body.name, "until": now + SESSION_S}
        response.set_cookie("tiryaq", token, max_age=SESSION_S, httponly=True, samesite="strict",
                            secure=os.environ.get("TIRYAQ_HTTPS") == "1")
        return {"ok": True}

    @app.post("/api/logout")
    def logout(request: Request, response: Response):
        service.sessions.pop(request.cookies.get("tiryaq", ""), None)
        response.delete_cookie("tiryaq")
        return {"ok": True}

    @app.get("/api/me")
    def whoami(user=Depends(me)):
        return user

    @app.get("/api/snapshot")
    def get_snapshot(snap=Depends(snapshot)):
        return snap

    @app.get("/api/incidents/{iid}/preview")
    def get_preview(iid: str, _=Depends(me)):
        return service.previews.get(iid)

    @app.get("/api/explore")
    def explore(table: str, trust: Literal["OK", "QUARANTINED"] | None = None, text: str = "", _=Depends(me)):
        if table not in pipeline.ORDER:
            raise HTTPException(404, "Unknown table")
        return service.reader.submit(report.explore, service.lake, table, trust, text[:100], 500).result(timeout=120)

    @app.get("/api/jobs")
    def jobs(_=Depends(me)):
        return list(reversed(service.jobs.values()))[:50]

    @app.post("/api/jobs", status_code=202)
    def start(body: JobRequest, user=Depends(me), snap=Depends(snapshot)):
        if not auth.can(user["role"], body.action):
            raise HTTPException(403, f"The {user['role']} role cannot {body.action}")
        if body.action not in ("detect", "prove") and body.incident not in snap["traces"]:
            raise HTTPException(404, "Unknown incident")
        return service.submit(user["name"], body.action, body.incident, body.note)

    @app.get("/api/live")
    def live(after: int = 0, _=Depends(me)):
        return service.live.state(after) if service.live else None

    @app.post("/api/live/bad-batch")
    def bad_batch(user=Depends(me), _=Depends(snapshot)):
        if not service.live:
            raise HTTPException(404, "The live feed is off")
        if not auth.can(user["role"], "detect"):
            raise HTTPException(403, f"The {user['role']} role cannot send test data")
        service.live.bad_next = True
        return {"ok": True}

    @app.get("/api/users")
    def list_users(_=Depends(admin)):
        return [{"name": n, "role": u["role"]} for n, u in service.users.all().items()]

    @app.put("/api/users")
    def put_user(body: NewUser, _=Depends(admin)):
        try:
            service.users.put(body.name, body.role, body.password)
        except ValueError as e:
            raise HTTPException(422, str(e).capitalize()) from e
        # A password reset must end that person's existing sessions.
        service.sessions = {k: v for k, v in service.sessions.items() if v["name"] != body.name}
        return {"ok": True}

    if web and Path(web).exists():
        app.mount("/assets", StaticFiles(directory=Path(web) / "assets"))

        @app.get("/{path:path}")
        def page(path: str):
            if path.startswith("api/"):
                raise HTTPException(404)
            return FileResponse(Path(web) / "index.html", headers={"Cache-Control": "no-cache"})
    return app


def serve(spark, data, users_file, port, web, live=False):
    import uvicorn

    from .live import LiveFeed
    lake = Lake(spark, root=data / "lake")
    lake.create()                                # adds tables introduced since this lake was made
    service = Service(lake, auth.Users(users_file))
    if live:
        service.live = LiveFeed(service, data)
    uvicorn.run(create_app(service, web), host="127.0.0.1", port=port, log_level="warning")
