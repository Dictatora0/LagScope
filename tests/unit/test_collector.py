from unittest.mock import Mock, patch

import pytest
import requests
import responses
from typer.testing import CliRunner

from lagscope.cli import incident_app
from lagscope.collector import Collector, Config, Kafka, fetch, healthy, measure
from lagscope.recording import Frame


def config(**extra):
    return Config(scope=dict(env="dev", topic="orders", group="shop", cluster="test"),
                  bootstrap="127.0.0.1:39192", **extra)


@responses.activate
def test_read_only_feed_and_scope():
    cfg = config(receipts="http://localhost:8888/receipts")
    responses.get(cfg.receipts, json=dict(scope=cfg.scope.model_dump(), receipts=[], complete=True))
    assert fetch(requests.Session(), cfg).complete
    responses.get(cfg.receipts, json=dict(scope=dict(cfg.scope.model_dump(),group="other"), receipts=[],complete=True))
    with pytest.raises(ValueError):
        fetch(requests.Session(), cfg)
    responses.get(cfg.receipts,status=302,headers={"Location":"http://elsewhere/receipts"})
    with pytest.raises(ValueError):
        fetch(requests.Session(), cfg)
    assert len(responses.calls) == 3
    with pytest.raises(ValueError):
        config(receipts="http://localhost:8888/inject")
    with pytest.raises(ValueError):
        config(unknown_topic="wrong")


@responses.activate
def test_prometheus_scoped_metrics():
    cfg = config(prometheus="http://localhost:9090")
    responses.get(cfg.prometheus+"/api/v1/query",json={"status":"success","data":{"result":[{"value":[1,"2"]}]}})
    result = measure(requests.Session(),cfg)
    assert result["commit_errors"] == 2 and result["handler"] == 2
    assert all("orders" in c.request.url and "shop" in c.request.url for c in responses.calls)


def test_health_requires_full_stable_prefix():
    samples = [Frame(t=t,sampled_ms=1000*t,partitions=[0],end=[t],commit=[t],owners=["x"],
                     members=1,state="STABLE",earliest=[0]) for t in (2,4,6,8)]
    assert healthy(samples,2)
    samples[1].owners[0] = None
    assert not healthy(samples,2)


def test_collect_command_dispatches_only_supplied_config(tmp_path):
    path = tmp_path/"route.json"
    path.write_text(config().model_dump_json())
    with patch("lagscope.collector.collect") as collect:
        result = CliRunner().invoke(incident_app,["collect","--config",str(path)])
    assert result.exit_code==0
    assert collect.call_count==1 and collect.call_args.args[0]==path


def test_kafka_scope_and_no_implicit_offsets():
    cfg = config(cluster_id="owned")
    with patch("lagscope.collector.AdminClient") as constructor:
        observer = Kafka(cfg)
        admin = constructor.return_value
        admin.describe_cluster.return_value.result.return_value.cluster_id="other"
        with pytest.raises(ValueError,match="unexpected broker cluster"):
            observer.status()
        assert not admin.describe_topics.called
        assert constructor.call_args.args[0]["allow.auto.create.topics"] is False


@responses.activate
def test_missing_feed_and_changing_watermarks_preserve_kafka(monkeypatch):
    cfg = config(receipts="http://localhost:8888/receipts",step=1,dense=True)
    db = Mock()
    db.record.return_value="snapshot"
    monkeypatch.setattr("lagscope.collector.time.sleep",lambda *_:None)
    with patch("lagscope.collector.Kafka") as kafka, requests.Session() as http:
        observer = Collector(cfg,db)
        def status(end,commit):
            return dict(partitions=[0],state="STABLE",members=1,owners=["A"],earliest=[0],
                        end=[end],commit=[commit]),True
        for t in range(1,7):
            monkeypatch.setattr("lagscope.collector.time.time_ns",lambda:t*1_000_000_000)
            responses.get(cfg.receipts,status=503 if t==6 else 200,
                          json=dict(scope=cfg.scope.model_dump(),receipts=[],complete=True))
            kafka.return_value.status.side_effect=[status(t,min(t,4)),status(t+int(t==5),min(t,4))]
            observer.sample(http,t)
        snap = db.record.call_args.args[0]
        assert len(snap.points)==6 and snap.points[3].complete
        assert not snap.points[-2].complete and not snap.points[-1].complete
        assert snap.points[-1].end==[6]
