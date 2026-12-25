"""Observe the actual lock edge before allowing the second event to proceed."""
import json
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event

import psycopg
from tenacity import retry, stop_after_delay, wait_fixed

from lagscope.demo import EXAMPLES
from lagscope.events import Webhook
from lagscope.store import Store
from experiments.bench.db import isolated, counts
from experiments.bench.rca import OUT, save


def race():
    ready, resume, registered = Event(), Event(), Event()
    pids = {}
    result = {}

    class Mixed(Store):
        def _event(self, db, alert, now, deliveries):
            receipt = super()._event(db, alert, now, deliveries)
            if not ready.is_set():
                pids["batch"] = db.info.backend_pid
                ready.set()
                assert resume.wait(8)
            return receipt

    class Manual(Store):
        @contextmanager
        def connect(self):
            with super().connect() as conn:
                pids["manual"] = conn.info.backend_pid
                registered.set()
                yield conn

    def attempt(name, call, *args):
        try:
            call(*args)
            result[name] = "committed"
        except psycopg.Error as exc:
            result[name] = exc.sqlstate

    with isolated() as db, ThreadPoolExecutor(2) as pool:
        old = Webhook.model_validate_json((EXAMPLES / "alerts.json").read_text()).alerts[0]
        new = old.model_copy(deep=True)
        new.labels.group = "second"
        original = db.receive(Webhook(alerts=[old]))[0]
        assert db.cancel(original["job_id"])
        batch = Webhook(alerts=[new, old])
        a = pool.submit(attempt, "batch", Mixed().receive, batch)
        assert ready.wait(4)
        b = pool.submit(attempt, "manual", Manual().restart, original["incident_id"])
        assert registered.wait(4)

        @retry(stop=stop_after_delay(3), wait=wait_fixed(.02), reraise=True)
        def edge():
            with db.connect() as conn:
                row = conn.execute("""SELECT wait_event, pg_blocking_pids(pid) AS owners
                  FROM pg_stat_activity WHERE pid=%s""", (pids["manual"],)).fetchone()
            assert pids["batch"] in row["owners"]
            return row["wait_event"]

        try:
            result["manual_wait"] = edge()
        finally:
            resume.set()
        a.result()
        b.result()
        result["before_redelivery"] = counts(db)
        db.receive(batch)
        result["after_redelivery"] = counts(db)
        assert result["after_redelivery"]["events"] == 2
        return result


if __name__ == "__main__":
    report = race()
    print(report)
    save(OUT / ("locks-" + os.environ.get("PHASE", "after") + ".json"), report)
