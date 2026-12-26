"""One-shot inference process. Input contains only the scoped snapshot and attempt."""
import json
import logging
import sys
import time

from importlib import import_module

from lagscope.diagnosis import Report, from_observations, verify
from lagscope.recording import Recording, decode
from lagscope.recheck import RecheckSession
from lagscope.telemetry import Session, Snapshot


def classify_error(error: Exception) -> str:
    status = getattr(error, "status_code", None)
    if status in (401, 403):
        return "permission"
    if status == 429:
        return "quota" if "insufficient_quota" in str(error) else "rate_limit"
    if isinstance(error, TimeoutError) or type(error).__name__ == "APITimeoutError" or status == 408:
        return "timeout"
    if isinstance(error, ConnectionError) or (status and status >= 500) or type(error).__name__ in (
            "APIConnectionError",):
        return "temporary"
    return "invalid"


def execute(snapshot: Snapshot, attempt: str, variant: str = "C", live: bool = False,
            first_empty: bool = False) -> dict:
    if isinstance(snapshot, Recording) or (variant == "R4" and snapshot.messages is not None):
        return import_module("lagscope.recovery").run(snapshot, attempt)
    if variant == "R4":
        variant = "R3C"
    if variant.startswith("R3"):
        if snapshot.messages is not None:
            return import_module("lagscope.deep").investigate(
                snapshot, attempt, variant[2:], live=live, first_empty=first_empty)
        variant = "D" if variant == "R3C" else "A3"
    start = time.monotonic()

    def read(name: str) -> list[dict]:
        nonlocal first_empty
        if name == "members" and first_empty:
            first_empty = False
            return []
        return snapshot.read(name)

    reader = RecheckSession if variant in ("A3", "D") else Session
    session = reader(snapshot, attempt, read=read, seconds=85 if live else 25)
    transport = None
    route = "AGENT_INVESTIGATION"
    supplement_error = None
    extra_tools = []
    added_refs = 0
    report = proposal = seed = None
    try:
        try:
            if variant in ("A2", "A3", "D"):
                seed = {name: session.query(name, {}) for name in ("members", "offsets", "metrics")}
                proposal = from_observations(seed)
                report = verify(session, proposal)
                route = "RULE_WITH_RECHECK" if getattr(session, "rechecks", 0) else "RULE_ONLY"
                if report.state == "insufficient":
                    route = outcome_for(report)
                # No inference over missing core signals. Slow API and unexplained
                # lag merit a separate path check, in the SAME budget and attempt.
                if variant == "D" and (report.facts.get("api_slow") or route == "PARTIAL_RESULT"):
                    route = "AGENT_INVESTIGATION"
            if route == "AGENT_INVESTIGATION":
                # The fixed adapter is loaded only on escalation. Importing Holmes
                # otherwise dominates cold start even for three local reads.
                agent = import_module("lagscope.agent")
                transport = agent.Transport(session.deadline, live)
                before = len(session.trace)
                extra, candidate = agent.investigate(session, transport, variant, seed=seed)
                if report is None:
                    report, proposal = extra, candidate
                else:
                    extra_tools = [e.tool for e in session.trace[before:]]
                    if not extra_tools:
                        supplement_error = "no_tool_call"
                    elif not extra.facts or not set(report.refs) <= set(extra.refs):
                        supplement_error = "verification_failed"
                    else:
                        added_refs = len(set(extra.refs) - set(report.refs))
                        report, proposal = extra, candidate
            outcome = {}
        except Exception as exc:
            if report is None:
                outcome = {"error": classify_error(exc)}
            else:
                supplement_error = classify_error(exc)
                outcome = {}
        if report is not None:
            outcome.update(report=report.model_dump(mode="json"),
                           proposal=proposal.model_dump(mode="json") if proposal else None)
        stats = {"supplement_tools": extra_tools, "added_refs": added_refs,
                 "route": route, "outcome": outcome_for(report) if report else "ERROR",
                 "rechecks": getattr(session, "rechecks", 0), "supplement_error": supplement_error,
                 "model": transport.model if transport else None,
                 "rounds": transport.rounds if transport else 0, "tool_calls": len(session.trace),
                 "feedback": transport.feedback if transport else [],
                 "finish_reasons": transport.finish_reasons if transport else [],
                 "reasoning_effort": "none" if transport and transport.no_thinking else None,
                 "input_tokens": transport.inputs if transport else None,
                 "output_tokens": transport.outputs if transport else None,
                 "elapsed_ms": round((time.monotonic() - start) * 1000, 3)}
        return {**outcome, "evidence": [e.model_dump(mode="json") for e in session.trace], "stats": stats}
    finally:
        session.close()


def outcome_for(report: Report) -> str:
    if report.state != "insufficient":
        return report.state.upper()
    return "PARTIAL_RESULT" if report.facts else "INSUFFICIENT_EVIDENCE"


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    payload = json.load(sys.stdin)
    try:
        result = execute(decode(payload["snapshot"]), payload["attempt"],
                         payload["variant"], payload["live"], payload["first_empty"])
    except Exception as exc:
        result = {"error": classify_error(exc)}
    print(json.dumps(result))
