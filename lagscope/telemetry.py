"""Attempt-scoped, bounded reads over timestamped telemetry. No model-supplied paths."""
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import BoundedSemaphore, Lock
from typing import Annotated, Callable, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator

Name = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]{1,80}$")]
NonNegative = Annotated[int, Field(ge=0, strict=True)]
Millis = Annotated[float, Field(ge=0, allow_inf_nan=False)]
TOOLS = {
    "members": ("Group member count over time", "members"),
    "offsets": ("Log end and committed offsets by partition", "messages"),
    "metrics": ("Per-message handler latency and order API latency", "ms"),
    "logs": ("Untrusted correlated log excerpts", "text"),
    "dependencies": ("Observed order API synchronous dependencies", "ms"),
}


def redact(value: str) -> str:
    value = re.sub(r"(?i)\b(?:bearer\s+|(?:authorization|(?:access[_-]?)?token|password|secret|api[_-]?key)[\"']?\s*[:=]\s*[\"']?(?:bearer\s+)?)[^\s,;\"']+", "[redacted]", value)
    value = re.sub(r"[\w.+-]+@[\w.-]+", "[email]", value)
    value = re.sub(r"\b(?:sk-|ghp_|eyJ)[\w.-]+", "[redacted]", value)
    return "".join(c if c.isprintable() else " " for c in value)[:180]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Scope(Strict):
    env: Name
    group: Name
    cluster: Name | None = None
    topic: Name | None = None
    service: Name | None = None

    @property
    def route(self) -> str:
        return "/".join(x or "" for x in (self.cluster, self.topic, self.service)).rstrip("/")


class Point(Strict):
    t: NonNegative
    sampled_ms: NonNegative | None = None
    visible_at: NonNegative | None = None
    completed: NonNegative | None = None
    failed: NonNegative | None = None
    committed_count: NonNegative | None = None
    commit_errors: NonNegative | None = None
    commit_ms: Millis | None = None
    members: NonNegative | None = None
    end: list[NonNegative] | None = Field(default=None, max_length=8)
    commit: list[NonNegative] | None = Field(default=None, max_length=8)
    handler: Millis | None = None
    api: Millis | None = None
    produced_per_s: Millis | None = None
    consumed_per_s: Millis | None = None
    log: str | None = Field(default=None, max_length=1024)
    sync_peer: Name | None = None
    sync_ms: Millis | None = None


class Segment(Strict):
    kind: Literal["consumer", "client", "server", "acquire", "sql"]
    trace: Name
    span: Name
    parent: Name
    start: int
    stop: int
    result: Literal["ok", "error", "timeout"]
    pid: int | None = None
    sqlstate: Name | None = None


class Witness(Strict):
    t: int
    trace: Name
    span: Name
    pid: int | None = None
    blocker: int | None = None
    wait: Name | None = None
    event: Name | None = None
    resource: Name | None = None
    size: int | None = None
    busy: int | None = None
    queued: int | None = None


class Message(Strict):
    topic: Name
    partition: NonNegative
    offset: NonNegative
    order: Name
    delivery: NonNegative
    trace: Name
    producer: Name
    visible_ms: NonNegative
    segments: list[Segment] = Field(max_length=6)
    witnesses: list[Witness] = Field(max_length=6)
    committed: bool


class Snapshot(Strict):
    scope: Scope
    source: Literal["synthetic", "kafka-prometheus"]
    decision: NonNegative
    step: int = Field(ge=1, le=60)
    messages: list[Message] | None = Field(default=None, max_length=160)
    baseline_end: NonNegative | None = None
    points: list[Point] = Field(max_length=240)

    @model_validator(mode="after")
    def chronological(self) -> "Snapshot":
        for point in self.points:
            if point.sampled_ms is not None and not (point.t-1)*1000 <= point.sampled_ms <= point.t*1000:
                raise ValueError("sample clock outside time grid")
            if point.log:
                point.log = redact(point.log)
        times = [p.t for p in self.points]
        if sorted(set(times)) != times:
            raise ValueError("expected unique, ascending UTC seconds")
        return self

    @property
    def window(self) -> tuple[int, int]:
        return self.reference_end - 3 * self.step, self.decision

    @property
    def reference_end(self) -> int:
        if self.baseline_end is not None:
            return self.baseline_end
        # Historical files start with a designated four-point healthy prefix.
        return min(self.decision - 3 * self.step, self.points[0].t + 3 * self.step) if self.points else self.decision - 3 * self.step

    def visible(self) -> list[Point]:
        return [p for p in self.points if self.window[0] <= p.t <= self.decision
                and (p.visible_at is None or p.visible_at <= self.decision)]

    def read(self, tool: str) -> list[dict]:
        rows = []
        for p in self.visible():
            if self.reference_end < p.t <= self.decision - 3 * self.step:
                continue
            values = {
                "members": {"members": p.members},
                "offsets": {"end": p.end, "commit": p.commit},
                "metrics": {"handler": p.handler, "api": p.api, "step": self.step,
                            "completed": p.completed, "failed": p.failed, "committed_count": p.committed_count,
                            "commit_errors": p.commit_errors, "commit_ms": p.commit_ms,
                            "produced_per_s": p.produced_per_s, "consumed_per_s": p.consumed_per_s},
                "logs": {"text": redact(p.log) if p.log else None},
                "dependencies": {"sync_peer": p.sync_peer, "sync_ms": p.sync_ms},
            }[tool]
            if any(x is not None for x in values.values()):
                rows.append({"t": p.t, **values})
        return rows


class Query(Strict):
    group: Name | None = None
    limit: int = Field(default=7, ge=1, le=7, strict=True)


class Evidence(Strict):
    id: str = Field(default_factory=lambda: uuid4().hex)
    attempt: str
    tool: str
    source: str
    scope: Scope
    window: tuple[int, int]
    collected: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    unit: str
    query: dict
    status: Literal["ok", "missing", "timeout", "error", "denied"]
    rows: list[dict] = Field(max_length=7)
    truncated: bool = False
    elapsed_ms: float = 0
    remaining: int | None = None


class BudgetExceeded(Exception):
    """The tool or model budget has been exhausted."""


class Session:
    def __init__(self, snapshot: Snapshot, attempt: str, *, calls: int = 7,
                 seconds: float = 25, timeout: float = 1,
                 read: Callable[[str], list[dict]] | None = None):
        self.snapshot = snapshot
        self.attempt = attempt
        self.remaining = calls
        self.deadline = time.monotonic() + seconds
        self.timeout = timeout
        self.read = read or snapshot.read
        self.lock = Lock()
        self.pool = ThreadPoolExecutor(max_workers=2)
        self.slots = BoundedSemaphore(2)
        self.trace: list[Evidence] = []

    def close(self) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)

    def query(self, tool: str, parameters: dict) -> Evidence:
        return self.perform(tool, parameters, TOOLS, self.read)

    def perform(self, tool: str, parameters: dict, catalog: dict, read: Callable) -> Evidence:
        start = time.monotonic()
        with self.lock:
            if self.remaining <= 0 or start >= self.deadline:
                raise BudgetExceeded
            self.remaining -= 1
            balance = self.remaining
        if tool not in catalog:
            raise ValueError("unknown tool")
        snap = self.snapshot
        evidence = Evidence(attempt=self.attempt, tool=tool, source=snap.source,
                            scope=snap.scope, window=snap.window, unit=catalog[tool][1],
                            query={}, status="denied", rows=[])
        try:
            args = Query.model_validate(parameters)
            if args.group not in (None, snap.scope.group):
                return evidence
            evidence.query = {"group": snap.scope.group, "limit": args.limit}
            until = min(self.deadline, start + self.timeout)
            if not self.slots.acquire(timeout=max(0, until - time.monotonic())):
                raise TimeoutError
            # A timed-out read retains its slot until it actually returns.
            future = self.pool.submit(read, tool)
            future.add_done_callback(lambda _: self.slots.release())
            rows = future.result(max(0, until - time.monotonic()))
            if any(not snap.window[0] <= row["t"] <= snap.decision for row in rows):
                raise ValueError("out-of-window observation")
            evidence.truncated = len(rows) > args.limit
            evidence.rows = rows[-args.limit:]
            evidence.status = "ok" if rows else "missing"
        except TimeoutError:
            evidence.status = "timeout"
        except ValueError:
            evidence.status = "denied"
        except Exception:
            evidence.status = "error"
        finally:
            with self.lock:
                evidence.elapsed_ms = round((time.monotonic()-start)*1000, 3)
                evidence.remaining = balance
                self.trace.append(evidence)
        return evidence
