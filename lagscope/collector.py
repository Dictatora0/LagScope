"""One explicit route per read-only collector. No Consumer, joins or offset writes."""
import json
import logging
import math
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

import psycopg
import requests
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicCollection, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, OffsetSpec, ResourceType
from pydantic import Field, model_validator

from lagscope.recording import Feed, Frame, Recording
from lagscope.store import Store
from lagscope.telemetry import Scope, Strict


class Config(Strict):
    scope: Scope
    bootstrap: str = Field(pattern=r"^[a-zA-Z0-9.-]+:[0-9]{1,5}$")
    step: int = Field(default=2, ge=1, le=60)
    dense: bool = False
    cluster_id: str | None = None
    receipts: str | None = None
    prometheus: str | None = None

    @model_validator(mode="after")
    def scoped(self):
        if not self.scope.cluster or not self.scope.topic:
            raise ValueError("cluster and topic required")
        for url, path in ((self.receipts,"/receipts"), (self.prometheus,"")):
            if url is not None:
                u = urlsplit(url)
                if (u.scheme not in {"http","https"} or not u.hostname or u.username is not None
                        or u.query or u.fragment or u.path != path):
                    raise ValueError("explicit read endpoint required")
        return self


def read(session, url, **kwargs):
    with session.get(url, timeout=(.4, .6), allow_redirects=False, stream=True, **kwargs) as response:
        if response.status_code != 200:
            raise ValueError("source unavailable")
        data = bytearray()
        for chunk in response.iter_content(65536):
            data.extend(chunk)
            if len(data) > 4_000_000:
                raise ValueError("response too large")
        return json.loads(data)


def fetch(session, config):
    feed = Feed.model_validate(read(session, config.receipts))
    if feed.scope != config.scope or any(r.topic != config.scope.topic for r in [*feed.receipts,*feed.messages,*feed.deliveries]):
        raise ValueError("foreign scope")
    return feed


def measure(session, config):
    result = {}
    if not config.prometheus:
        return result
    labels = "{" + ",".join(f'{key}="{value}"' for key, value in
                            config.scope.model_dump(exclude_none=True).items()) + "}"
    for name, metric in (("produced_per_s","produced_total"), ("consumed_per_s","consumed_total"),
                         ("commit_errors","commit_errors_total"), ("handler","handler_ms")):
        query = "lagscope_" + metric + labels
        if name.endswith("_s"):
            query = f"rate({query}[10s])"
        try:
            data = read(session, config.prometheus+"/api/v1/query", params={"query":query})
            item, = data["data"]["result"]
            value = float(item["value"][1])
            if data["status"] == "success" and math.isfinite(value) and value >= 0:
                if name != "commit_errors" or value.is_integer():
                    result[name] = int(value) if name == "commit_errors" else value
        except (requests.RequestException, KeyError, TypeError, ValueError, IndexError):
            logging.warning("missing metric %s", name)
    return result


class Kafka:
    def __init__(self, config):
        self.config = config
        self.admin = AdminClient({"bootstrap.servers":config.bootstrap, "allow.auto.create.topics":False,
                                  "socket.timeout.ms":2000})

    def status(self):
        cfg, admin = self.config, self.admin
        topic, group = cfg.scope.topic, cfg.scope.group
        if cfg.cluster_id and admin.describe_cluster(request_timeout=2).result(3).cluster_id != cfg.cluster_id:
            raise ValueError("unexpected broker cluster")
        desc = admin.describe_topics(TopicCollection([topic]), request_timeout=2)[topic].result(3)
        parts = sorted(p.id for p in desc.partitions)
        if not 1 <= len(parts) <= 8:
            raise ValueError("unsupported partition count")
        tps = [TopicPartition(topic, n) for n in parts]
        commits = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group, tps)],
                                                   request_timeout=2)[group].result(3).topic_partitions
        offsets = {p.partition:p.offset for p in commits if p.topic == topic and not p.error and p.offset >= 0}
        if sorted(offsets) != parts:
            raise ValueError("uninitialized partition")
        status = admin.describe_consumer_groups([group], request_timeout=2)[group].result(3)
        owners = {}
        for member in status.members:
            for tp in member.assignment.topic_partitions:
                if tp.topic == topic:
                    if tp.partition in owners or tp.partition not in parts:
                        raise ValueError("ambiguous assignment")
                    owners[tp.partition] = member.client_id
        def bounds(spec):
            fs = admin.list_offsets({p:spec for p in tps}, request_timeout=2)
            return [fs[p].result(3).offset for p in tps]

        dense = False
        if cfg.dense:
            resource = ConfigResource(ResourceType.TOPIC, topic)
            try:
                props = admin.describe_configs([resource], request_timeout=2)[resource].result(3)
                dense = props["cleanup.policy"].value == "delete"
            except (KeyError, KafkaException, TimeoutError):
                logging.warning("cannot establish topic cleanup policy")
        return dict(partitions=parts, members=len(status.members), state=status.state.name,
                    owners=[owners.get(n) for n in parts], commit=[offsets[n] for n in parts],
                    earliest=bounds(OffsetSpec.earliest()), end=bounds(OffsetSpec.latest())), dense


def healthy(points, step):
    if len(points) != 4:
        return False
    base = points[0]
    return (all(p.t == base.t + i*step and p.state == "STABLE" and p.members and p.members == base.members
                and p.partitions == base.partitions and all(p.owners) and p.owners == base.owners
                and p.end == p.commit and p.commit_errors == base.commit_errors
                for i,p in enumerate(points))
            and all(all(x <= y for x,y in zip(a.commit,b.commit)) for a,b in zip(points,points[1:]))
            and sum(points[-1].commit) > sum(base.commit))


class Collector:
    def __init__(self, cfg, store):
        self.cfg, self.store = cfg, store
        self.kafka = Kafka(cfg)
        self.points = []
        self.receipts, self.exits, self.messages, self.deliveries = {}, {}, {}, {}
        self.dense = cfg.dense

    def sample(self, session, t):
        start = time.monotonic()
        metrics = measure(session, self.cfg)
        feed = None
        prior = None
        if self.cfg.receipts:
            prior, _ = self.kafka.status()
            try:
                feed = fetch(session, self.cfg)
            except (ValueError, requests.RequestException):
                logging.warning("receipt source unavailable or out of scope")
        status, dense = self.kafka.status()
        ms = time.time_ns() // 1_000_000
        if not (t-1)*1000 <= ms <= t*1000:
            raise TimeoutError("missed sample grid")
        consistent = feed and feed.complete and all(
            prior[key] == status[key] for key in ("partitions","commit","end","earliest"))
        point = Frame(t=t, sampled_ms=ms, visible_at=t, **status, **metrics,
                      complete=bool(consistent), debits=feed.debits if feed else None)
        if len(self.points) >= 240:
            self.points.clear()
            self.receipts.clear()
            self.exits.clear()
            self.deliveries.clear()
            self.messages.clear()
            self.dense = self.cfg.dense
        self.points.append(point)
        self.dense &= dense
        if feed:
            for r in [*feed.receipts, *feed.exits]:
                if r.at_ms <= ms:
                    dst = self.exits if hasattr(r,"code") else self.receipts
                    key = r.model_dump_json(exclude={"seen_ms"})
                    dst.setdefault(key, r.model_copy(update={"seen_ms":ms}))
            for d in feed.deliveries:
                if d.at_ms <= ms:
                    self.deliveries.setdefault(d.request, d.model_copy(update={"seen_ms":ms}))
            for msg in feed.messages:
                if msg.visible_ms <= ms:
                    self.messages[msg.trace, msg.visible_ms if not msg.segments else msg.segments[0].span] = msg
        # Bound memory even when the route has not established a prefix yet.
        if len(self.receipts)>2000:
            for previous in self.points:
                previous.complete = False
        for cache, limit in ((self.receipts,2000),(self.exits,64),(self.messages,160),(self.deliveries,2000)):
            for key in list(cache)[:-limit]:
                del cache[key]
        if len(self.points) < 4:
            return
        if not healthy(self.points[:4], self.cfg.step):
            self.points.pop(0)
            return
        snap = Recording(scope=self.cfg.scope, source="kafka-prometheus", schema_version="r4",
                         origin="live", step=self.cfg.step, dense=self.dense, decision=t,
                         baseline_end=self.points[3].t, points=self.points,
                         receipts=list(self.receipts.values())[-2000:], exits=list(self.exits.values())[-64:],
                         deliveries=list(self.deliveries.values())[-2000:], messages=list(self.messages.values())[-160:])
        elapsed = 1000*(time.monotonic()-start)
        time.sleep(max(0,t-time.time()))
        key = self.store.record(snap)
        print(json.dumps(dict(snapshot=key, t=t, read_ms=round(elapsed,2),
                              bytes=len(snap.model_dump_json().encode()))), flush=True)


def collect(path, store):
    cfg = Config.model_validate_json(Path(path).read_bytes())
    collector = Collector(cfg,store)
    with requests.Session() as session:
        session.trust_env = False
        t = math.ceil(time.time()+.7)
        while True:
            time.sleep(max(0, t-.7-time.time()))
            try:
                collector.sample(session,t)
            except (ValueError, KafkaException, TimeoutError, psycopg.OperationalError) as exc:
                logging.warning("observation missed at %d (%s)", t, type(exc).__name__)
            t += cfg.step
            while t <= time.time():
                t += cfg.step


if __name__ == "__main__":
    collect(sys.argv[1], Store())
