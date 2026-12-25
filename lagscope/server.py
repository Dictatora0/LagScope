"""LagScope HTTP entry point. Only incident routes and liveness are exposed."""
import os
from contextlib import asynccontextmanager
from secrets import compare_digest

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from holmes.utils.auth import extract_api_key
from lagscope.api import build
from lagscope.store import Store


def create_app(store: Store, api_key: str = "") -> FastAPI:
    incidents = build(store)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        async with incidents.router.lifespan_context(incidents):
            yield

    service = FastAPI(title="LagScope", lifespan=lifespan, openapi_url=None)

    if api_key:
        @service.middleware("http")
        async def authenticate(request: Request, call_next):
            if request.url.path != "/healthz" and not compare_digest(
                extract_api_key(request).encode(), api_key.encode()
            ):
                return JSONResponse({"code": "unauthorized"}, status_code=401)
            return await call_next(request)

    @service.get("/healthz")
    def health() -> dict[str, str]:
        return {"service": "LagScope", "status": "ok"}

    service.mount("/api/incident", incidents, name="incident")
    return service


app = create_app(Store(), os.getenv("LAGSCOPE_API_KEY", ""))
