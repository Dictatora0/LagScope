import re
from copy import deepcopy

import pytest

from experiments.bench import recovery
from experiments.bench.recovery import negative_controls, sample, verify_trial
from experiments.bench.recovery_load import percentiles, compare
from lagscope.api import recovery_events


def test_paired_queue_measurement():
    assert percentiles(range(1,101)) == dict(p50=50,p95=95,p99=99)
    assert compare([dict(arm="before",queue=[100]*20),dict(arm="after",queue=[15]*20)])["p95_reduction"] == .85


def test_recovery_seal_and_mutations():
    case = sample()
    row = verify_trial(case)
    assert row["recognized"] and row["duplicates"] == 1 and not row["missing"]
    for path in (("truth","stock",0,"qty"), ("boundary","offset"), ("final-report","investigation","peak")):
        changed = deepcopy(case)
        node = changed
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] += 1
        with pytest.raises((AssertionError,ValueError)):
            verify_trial(changed)


def test_negative_controls_are_reported_separately():
    controls = negative_controls(sample())
    assert len(controls)>=6 and all(controls.values())


def test_demo_links_survive_teardown(tmp_path,monkeypatch):
    monkeypatch.setattr(recovery,"OUT",tmp_path)
    recovery.demo()
    pages = list(tmp_path.glob("*.html"))
    assert len(pages)==3
    for page in pages:
        html = page.read_text()
        assert "脱敏录制回放" in html
        urls = re.findall(r'href="([^"]+)"',html)
        assert urls and all((tmp_path/url).is_file() for url in urls if not url.startswith("#"))
    assert "幂等命中" in (tmp_path/"index.html").read_text()


def test_ui_recovery_events_in_observed_time_order():
    info = sample()["final-report"]["investigation"]
    events = recovery_events(info)
    stamps = [t for t,_,_ in events]
    assert stamps == sorted(stamps)
    assert {kind for _,kind,_ in events} == {"exit","change","redelivery"}
