import hashlib
import json
import tarfile
from threading import Thread

import pytest

from experiments.bench.pack import package, probe_files
from experiments.bench.lab_model import MANIFEST, stage
from experiments.bench.remote import authorized_endpoint, unique_run
from experiments.lab import record


def test_pause_waits_for_ack_before_measuring(monkeypatch):
    calls = []

    class Producer:
        def __init__(self, options):
            pass

        def poll(self, timeout):
            pass

        def flush(self, timeout):
            calls.append("ack")
            return 0

    class Observer:
        def ready(self, drained):
            assert drained and calls == ["ack"]
            return 1, [4, 5], [4, 5]

    monkeypatch.setattr(record, "Producer", Producer)
    work = record.Workload()
    work.rate = 0
    work.delay = .35
    # Start producer only once drain has requested a pause.
    worker = Thread(target=work.produce)
    wait = work.flushed.wait

    def start_and_wait(timeout):
        worker.start()
        return wait(timeout)

    monkeypatch.setattr(work.flushed, "wait", start_and_wait)
    try:
        assert work.drain(Observer()) == (1, [4, 5], [4, 5])
        assert work.delay == .05 and work.rate == 0
    finally:
        work.stop.set()
        worker.join(1)
    assert not worker.is_alive()


def test_fault_restored_on_capture_error(monkeypatch):
    class Observer:
        def ready(self):
            pass

        def sample(self, when):
            if work.delay > .05:
                raise ValueError("late")
            return None

    work = record.Workload()
    monkeypatch.setattr(work.flushed, "wait", lambda timeout: True)
    observer = Observer()
    monkeypatch.setattr(observer, "ready", lambda drained=False: (1, [4, 5], [4, 5]))
    with pytest.raises(ValueError, match="late"):
        record.capture(observer, work, "slow")
    assert work.delay == .05 and work.rate == 0


def test_remote_package_excludes_host_state(tmp_path):
    archive = package(tmp_path)
    manifest = json.loads(archive.with_suffix(".manifest.json").read_text())
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == manifest["sha256"]
    with tarfile.open(archive) as bundle:
        assert set(bundle.getnames()) == set(manifest["files"])
        for item in bundle:
            assert item.isfile()
            assert not any(k in item.name for k in (".rca", "recorded/", "results/", ".env", ".log", ".pyc"))
            content = bundle.extractfile(item).read()
            assert hashlib.sha256(content).hexdigest() == manifest["files"][item.name]
        assert "LICENSE" in bundle.getnames()
        assert "holmes/core/tool_calling_llm.py" in bundle.getnames()
        assert "experiments/bench/frozen/test.jsonl" in bundle.getnames()
        assert "experiments/bench/probe.py" not in bundle.getnames()
    probe_files(tmp_path / "supplement")
    assert (tmp_path / "supplement/experiments/bench/probe.py").is_file()
    assert (tmp_path / "supplement/lagscope/recheck.py").is_file()


def test_lab_endpoint_and_run_isolation(tmp_path):
    assert authorized_endpoint("http://127.0.0.1:9000/v1")
    for url in ("https://example.org/v1", "http://127.0.0.1:8000/v1?url=x",
                "http://user@127.0.0.1:80/v1", "http://127.0.0.1/v1", ""):
        assert not authorized_endpoint(url)
    first = unique_run(tmp_path)
    second = unique_run(tmp_path)
    assert first != second and first.is_dir() and second.is_dir()


def test_stage_only_named_files_and_verify_digest(tmp_path):
    shared = tmp_path / "source"
    private = tmp_path / "private"
    (shared / MANIFEST).parent.mkdir(parents=True)
    (shared / "blobs").mkdir()
    sample = b"fixture"
    key = hashlib.sha256(sample).hexdigest()
    path = shared / "blobs" / ("sha256-" + key)
    path.write_bytes(sample)
    meta = {"config": {"size": len(sample), "digest": "sha256:" + key}, "layers": []}
    (shared / MANIFEST).write_text(json.dumps(meta))
    stage(shared, private)
    copy = private / path.relative_to(shared)
    assert copy.read_bytes() == sample and not copy.samefile(path)
    assert path.read_bytes() == sample
    path.write_bytes(b"invalid")
    with pytest.raises(ValueError, match="checksum"):
        stage(shared, tmp_path / "another")
    meta["config"]["digest"] = "../../file"
    (shared / MANIFEST).write_text(json.dumps(meta))
    with pytest.raises(ValueError, match="digest"):
        stage(shared, tmp_path / "other")
