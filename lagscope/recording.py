"""Versioned, bounded telemetry. The original Snapshot wire format stays frozen."""
from typing import Literal

from pydantic import Field, model_validator

from lagscope.events import digest
from lagscope.telemetry import Message, Name, NonNegative, Point, Scope, Snapshot, Strict


def request_digest(order: str, sku: int) -> str:
    return digest({"order": order, "sku": sku, "quantity": 1})


class Delivery(Strict):
    topic: Name
    partition: NonNegative
    offset: NonNegative
    order: Name
    actor: Name
    request: Name  # fresh for each Kafka delivery, stable across HTTP retries
    at_ms: NonNegative
    seen_ms: NonNegative | None = None


class Receipt(Delivery):
    sku: NonNegative
    fingerprint: Name
    result: dict[str, str | int]
    outcome: Literal["applied", "duplicate", "conflict"]
    trace: Name


class Exit(Strict):
    actor: Name
    at_ms: NonNegative
    code: int
    seen_ms: NonNegative | None = None


class Feed(Strict):
    scope: Scope
    complete: bool
    receipts: list[Receipt] = Field(max_length=2000)
    deliveries: list[Delivery] = Field(default_factory=list, max_length=2000)
    exits: list[Exit] = Field(default_factory=list, max_length=64)
    messages: list[Message] = Field(default_factory=list, max_length=160)
    # Stock totals must refer to this scope alone.
    debits: NonNegative | None = None


class Frame(Point):
    partitions: list[NonNegative] = Field(min_length=1, max_length=8)
    owners: list[Name | None] = Field(max_length=8)
    state: Name
    earliest: list[NonNegative] = Field(max_length=8)
    complete: bool = False
    debits: NonNegative | None = None

    @model_validator(mode="after")
    def aligned(self):
        n = len(self.partitions)
        if (self.partitions != sorted(set(self.partitions)) or self.sampled_ms is None
                or any(len(v or []) != n for v in (self.end, self.commit, self.owners, self.earliest))):
            raise ValueError("unaligned partition samples")
        return self


class Recording(Snapshot):
    schema_version: Literal["r4"] = "r4"
    origin: Literal["live", "replay", "fixture"]
    dense: bool = False
    points: list[Frame] = Field(min_length=4, max_length=240)
    receipts: list[Receipt] = Field(default_factory=list, max_length=2000)
    deliveries: list[Delivery] = Field(default_factory=list, max_length=2000)
    exits: list[Exit] = Field(default_factory=list, max_length=64)

    @model_validator(mode="after")
    def bounded(self):
        if (not self.scope.topic or not self.scope.cluster or self.points[-1].t != self.decision
                or self.baseline_end != self.points[3].t or self.visible() != self.points
                or any(r.seen_ms is None or not r.at_ms <= r.seen_ms <= self.points[-1].sampled_ms
                       for r in [*self.receipts, *self.exits, *self.deliveries])
                or any(m.visible_ms > self.points[-1].sampled_ms
                       or any(s.stop > m.visible_ms for s in m.segments)
                       or any(w.t > m.visible_ms for w in m.witnesses) for m in self.messages or [])):
            raise ValueError("unscoped or future evidence")
        return self


def decode(payload: dict) -> Snapshot:
    cls = Recording if payload.get("schema_version") == "r4" else Snapshot
    return cls.model_validate(payload)
