"""Private webhook receiver. Synchronous routes run in FastAPI's thread pool."""
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal, Protocol
from uuid import UUID

import psycopg
from psycopg_pool import TooManyRequests
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from jinja2 import Environment, FileSystemLoader

from lagscope.events import Webhook
from lagscope.store import Busy, Overloaded, Store


class InvestigationIO(Protocol):
    def receive(self, body: Webhook) -> list[dict]: ...
    def job(self, ident: UUID) -> dict: ...
    def evidence(self, ident: UUID, ref: str) -> dict: ...


def investigation_api(store: InvestigationIO, *, lifespan=None) -> FastAPI:
    app = FastAPI(title="LagScope · 订单事件调查", lifespan=lifespan)

    @app.exception_handler(Overloaded)
    async def full(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"code": "queue_full"}, status_code=429, headers={"Retry-After": "2"})

    @app.exception_handler(psycopg.OperationalError)
    @app.exception_handler(psycopg.errors.UndefinedTable)
    @app.exception_handler(TooManyRequests)
    async def unavailable(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"code": "unavailable"}, status_code=503, headers={"Retry-After": "2"})

    @app.exception_handler(RequestValidationError)
    @app.exception_handler(ValueError)
    async def invalid(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"code": "invalid_request"}, status_code=422)

    @app.exception_handler(KeyError)
    async def missing(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"code": "not_found"}, status_code=404)

    @app.exception_handler(Busy)
    async def conflict(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse({"code": "investigation_active"}, status_code=409)

    @app.post("/alerts", status_code=202)
    def webhook(body: Webhook) -> list[dict]:
        return store.receive(body)

    @app.get("/investigations/{ident}")
    def investigation(ident: UUID) -> dict:
        return store.job(ident)

    @app.get("/investigations/{ident}/evidence/{ref}")
    def evidence(ident: UUID, ref: str) -> dict:
        return store.evidence(ident, ref)

    return app


def recovery_events(info: dict) -> list[tuple]:
    # Broker assignment is a sampled observation. A business receipt may
    # precede the first sample that confirms the new owner.
    events = [(r["at_ms"],"exit",r) for r in info["exits"]]
    events.extend((r["t"]*1000,"change",r) for r in info["changes"])
    events.extend((r["at_ms"],"redelivery",r) for r in info["redeliveries"])
    return sorted(events,key=lambda e:e[0])


def build(store: Store, *, pooled: bool = True) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        with store.pooled():
            yield

    app = investigation_api(store, lifespan=lifespan if pooled else None)
    app.state.store = store

    templates = Environment(loader=FileSystemLoader(Path(__file__).parent), autoescape=True)
    templates.filters["recovery_events"] = recovery_events
    templates.filters["utc"] = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%F %T")

    def render(request: Request, **context) -> HTMLResponse:
        root = request.scope.get("root_path", "").rstrip("/")
        html = templates.get_template("dashboard.html").render(root=root, **context)
        return HTMLResponse(html, headers={"Cache-Control": "no-store",
            "Content-Security-Policy": "default-src 'none'; script-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'"})

    @app.get("/ui", response_class=HTMLResponse)
    def overview(request: Request, offset: int = Query(0, ge=0)) -> HTMLResponse:
        rows = store.incidents(offset, 21)
        return render(request, incidents=rows[:20], offset=offset, more=len(rows) > 20)

    @app.get("/ui/incidents/{ident}", response_class=HTMLResponse)
    def latest(request: Request, ident: UUID) -> HTMLResponse:
        incident = store.details(ident, 0, 20)
        return render(request, incident=incident, job=store.job(incident["jobs"][0]["id"]))

    @app.get("/ui/investigations/{ident}", response_class=HTMLResponse)
    def detail(request: Request, ident: UUID) -> HTMLResponse:
        job = store.job(ident)
        return render(request, incident=store.details(job["incident_id"], 0, 20), job=job)

    @app.get("/readyz")
    def ready() -> dict:
        store.ready()
        return {"ready": True}

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics() -> str:
        return store.metrics()

    @app.get("/incidents")
    def incidents(offset: int = Query(0, ge=0), limit: int = Query(20, ge=1, le=100)) -> list[dict]:
        return store.incidents(offset, limit)

    @app.get("/incidents/{ident}")
    def incident(ident: UUID, offset: int = Query(0, ge=0),
                 limit: int = Query(20, ge=1, le=100)) -> dict:
        return store.details(ident, offset, limit)

    @app.post("/incidents/{ident}/investigations", status_code=202)
    def restart(ident: UUID, mode: Literal["latest", "replay"] = "latest") -> dict:
        return {"job_id": store.restart(ident, mode)}

    @app.post("/investigations/{ident}/cancel")
    def cancel(ident: UUID) -> dict:
        if not store.cancel(ident):
            store.job(ident)
            raise HTTPException(409, "already_terminal")
        return {"state": "cancelled"}

    return app


app = build(Store())
