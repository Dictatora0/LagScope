"""Transport identity, lifecycle identity and incident correlation are distinct."""
import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Literal

from pydantic import AwareDatetime, BaseModel, Field, model_validator

from lagscope.telemetry import Name, Scope, redact

if TYPE_CHECKING:
    from holmes.plugins.sources.prometheus.models import PrometheusAlert


WINDOW = timedelta(minutes=5)


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


class Labels(BaseModel):
    env: Name
    group: Name
    alertname: Name
    instance: Name | None = None
    partition: Name | None = None
    service: Name | None = None
    cluster: Name | None = None
    topic: Name | None = None

    @model_validator(mode="after")
    def applicable(self) -> "Labels":
        if (self.alertname != "OrderEventLag" or bool(self.cluster) != bool(self.topic)
                or self.service not in (None, "consumer", "order-processing", "order-consumer")):
            raise ValueError("unsupported consumer route")
        return self


class Alert(BaseModel):
    labels: Labels
    startsAt: AwareDatetime
    endsAt: AwareDatetime | None = None
    fingerprint: Name | None = None
    status: Literal["firing", "resolved"]
    annotations: dict[str, str] = Field(default_factory=dict, max_length=32)

    @model_validator(mode="after")
    def valid_resolution(self) -> "Alert":
        if self.status == "resolved" and (self.endsAt is None or self.endsAt < self.startsAt):
            raise ValueError("invalid endsAt")
        return self

    @property
    def scope(self) -> Scope:
        return Scope(env=self.labels.env, group=self.labels.group, cluster=self.labels.cluster,
                     topic=self.labels.topic, service=self.labels.service)

    @property
    def grouping(self) -> str:
        parts = [self.labels.env, self.labels.group, self.labels.alertname]
        return digest(parts + ([self.scope.route] if self.scope.route else []))

    @property
    def cycle(self) -> str:
        sender = self.fingerprint or digest(self.labels.model_dump(exclude={"cluster", "topic"}))
        return digest([self.grouping, sender, self.startsAt.astimezone(timezone.utc).isoformat()])

    @property
    def key(self) -> str:
        return digest([self.cycle, self.status])

    @property
    def summary(self) -> str:
        return redact(self.annotations.get("summary", "")[:2048])


class Webhook(BaseModel):
    alerts: list[Alert] = Field(min_length=1, max_length=200)

    @classmethod
    def from_alertmanager(cls, alerts: list["PrometheusAlert"]) -> "Webhook":
        # Pull API uses active; webhooks use firing. Both must hash to the
        # same event. A predicted endsAt on an active alert is not a recovery.
        return cls(alerts=[
            Alert.model_validate({
                "labels": a.labels, "fingerprint": a.fingerprint,
                "status": "firing" if a.status == "active" else a.status,
                "startsAt": a.startsAt, "endsAt": a.endsAt if a.status == "resolved" else None,
                "annotations": a.annotations,
            })
            for a in alerts
        ])


def belongs(start: datetime, first: datetime, last: datetime, closed: datetime | None) -> bool:
    # Closed intervals are inclusive. A firing after recovery is a new incident.
    return first - WINDOW <= start <= (closed if closed is not None else last + WINDOW)
