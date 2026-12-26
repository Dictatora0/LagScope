"""One bounded inference subprocess per worker. No long transactions or inherited credentials."""
import argparse
import json
import logging
import os
import signal
import subprocess
import sys
import time
from threading import Event
from types import FrameType
from typing import Callable
from uuid import uuid4

import psycopg
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt, wait_random_exponential

from lagscope.deep import Verdict, validate
from lagscope.diagnosis import Proposal, Report, verify
from lagscope.recording import Recording
from lagscope.recovery import checked
from lagscope.store import Claim, LostLease, Store
from lagscope.telemetry import Evidence, Session, Snapshot


def run_child(snapshot: Snapshot, attempt: str, heartbeat: Callable[[], None] | None = None,
              *, variant: str = "C", live: bool = False, timeout: float | None = None,
              first_empty: bool = False) -> dict:
    env = {"LITELLM_LOCAL_MODEL_COST_MAP": "True", "PYTHONUTF8": "1", "HOME": os.path.abspath(".rca")}
    if live:
        if snapshot.source != "synthetic":
            raise ValueError("private recordings cannot use remote inference")
        for key in ("RCA_MODEL", "RCA_API_KEY", "RCA_BASE_URL"):
            env[key] = os.environ[key]
        if os.getenv("RCA_REASONING_EFFORT") == "none":
            env["RCA_REASONING_EFFORT"] = "none"
    payload = json.dumps(dict(snapshot=snapshot.model_dump(mode="json"), attempt=attempt,
                              variant=variant, live=live, first_empty=first_empty))
    deadline = time.monotonic() + (timeout if timeout is not None else (95 if live else 32))
    with subprocess.Popen([sys.executable, "-m", "lagscope.child", str(os.getpid())], text=True, env=env,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as process:
        try:
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    out, _ = process.communicate(payload, timeout=min(1, remaining))
                    if process.returncode:
                        return {"error": "worker_exit"}
                    return json.loads(out)
                except subprocess.TimeoutExpired:
                    payload = None
                    if heartbeat:
                        heartbeat()
            return {"error": "timeout"}
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()


def checked_report(snapshot: Snapshot, attempt: str, result: dict, evidence: list[Evidence],
                   *, variant: str | None = None) -> Report:
    # Publication never trusts a positive report serialized by the inference child.
    if (isinstance(snapshot, Recording) or (variant == "R4" and snapshot.messages is not None)
            or result["stats"].get("policy_version") == "r4"):
        return checked(snapshot, attempt, evidence)
    candidate = Report.model_validate(result["report"])
    if candidate.state == "insufficient" and not candidate.refs:
        return Report(window=snapshot.window, missing=candidate.missing, next_checks=candidate.next_checks)
    session = Session(snapshot, attempt)
    try:
        session.trace = evidence
        core = Proposal.model_validate(result["proposal"])
        if snapshot.messages is not None and result["stats"].get("policy_version") == "r3.1":
            answer = Verdict.model_validate(result["verdict"]) if result.get("verdict") else None
            return validate(session, core, answer, (candidate.investigation or {}).get("stop",""))
        return verify(session, core)
    finally:
        session.close()


DB_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


class Stopping(Exception):
    """SIGTERM while inference was in progress."""


def publish_checked(store: Store, claim: Claim, report: Report, stats: dict) -> None:
    for attempt in Retrying(retry=retry_if_exception_type(DB_ERRORS), stop=stop_after_attempt(3),
                            wait=wait_random_exponential(multiplier=.1, max=.5), reraise=True):
        with attempt:
            if attempt.retry_state.attempt_number > 1 and store.published(claim):
                return
            # If the first transaction is still completing, the row lock and
            # lease fence decide the winner. No model execution on this path.
            store.publish(claim, report, stats)


class Shutdown:
    """Single-threaded stop flag. Signal callbacks may interrupt each other."""

    def __init__(self) -> None:
        self.requested = False

    def request(self, signum: int, frame: FrameType | None) -> None:
        # Event.set() can deadlock if SIGINT/SIGTERM interrupts a condition
        # wait or a previous signal handler while the same lock is held.
        self.requested = True

    def is_set(self) -> bool:
        return self.requested

    def wait(self, timeout: float) -> bool:
        # Bound shutdown latency during idle polling and tenacity backoff.
        deadline = time.monotonic() + timeout
        while not self.requested:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(.1, remaining))
        return self.requested


def work(store: Store, holder: str, live: bool = False, *, stop: Event | Shutdown | None = None,
         variant: str = "C", runner: Callable | None = None) -> bool:
    claim = store.claim(holder)
    if claim is None:
        return False
    try:
        def heartbeat() -> None:
            if stop and stop.is_set():
                raise Stopping
            store.heartbeat(claim)

        if stop and stop.is_set():
            raise Stopping
        snap = store.snapshot(claim.snapshot_id)
        if not snap:
            alert = store.job(claim.id)
            t = int(alert["anchor_at"].timestamp())
            publish_checked(store, claim, Report(window=(t, t), missing=["telemetry"],
                                        next_checks=["导入匹配时间与消费组的观测后重新调查"]),
                          {"tool_calls": 0, "rounds": 0, "route": "INSUFFICIENT_EVIDENCE"})
            return True
        store.progress(claim, "investigating")
        try:
            result = (runner or run_child)(snap, claim.attempt, heartbeat, live=live, variant=variant)
        except (ValueError, KeyError):
            store.fail(claim, "invalid")
            return True
        evidence = [Evidence.model_validate(e) for e in result.get("evidence", [])]
        if "error" in result:
            store.fail(claim, result["error"], evidence=evidence, stats=result.get("stats"))
        else:
            store.progress(claim, "collected", evidence)
            report = checked_report(snap, claim.attempt, result, evidence, variant=variant)
            publish_checked(store, claim, report, result["stats"])
    except Stopping:
        try:
            store.fail(claim, "worker_exit")
        except LostLease:
            pass
    except LostLease:
        # A takeover/cancel wins. Never retry writes with a freshly fetched token.
        pass
    return True


def serve(store: Store, holder: str, stop: Event | Shutdown, live: bool = False, variant: str = "C") -> None:
    def tick() -> None:
        if not stop.is_set() and not work(store, holder, live, stop=stop, variant=variant):
            stop.wait(.3)

    def disconnected(state) -> None:
        logging.warning("database unavailable, reconnect attempt %s", state.attempt_number)

    # A lost heartbeat, claim or progress ACK is not replayed. The old lease
    # expires before a new attempt can be admitted by PostgreSQL.
    reconnect = Retrying(retry=retry_if_exception_type(DB_ERRORS), sleep=stop.wait,
                         wait=wait_random_exponential(multiplier=.5, min=.1, max=5),
                         before_sleep=disconnected)
    while not stop.is_set():
        reconnect(tick)


def run_worker(*, once: bool, policy: str, live: bool = False, store: Store | None = None) -> None:
    variant = {"agent": "C", "rules": "A3", "hybrid": "D", "tree": "R4", "dynamic": "R3D", "fixed": "R3B"}[policy]
    stop = Shutdown()
    previous = {sig: signal.signal(sig, stop.request) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        holder = uuid4().hex
        database = store or Store()
        if once:
            work(database, holder, live, stop=stop, variant=variant)
        else:
            serve(database, holder, stop, live, variant)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--policy", choices=["agent", "rules", "hybrid", "tree", "dynamic", "fixed"], default="agent")
    args = parser.parse_args()
    run_worker(once=args.once, policy=args.policy, live=args.live)
