"""Optional single supplementary observation, charged to the same session."""
from tenacity import Retrying, retry_if_result, stop_after_attempt

from lagscope.diagnosis import CORE
from lagscope.telemetry import Evidence, Session


class RecheckSession(Session):
    """Reserve at most one re-read across all concurrent tools. No model correction."""

    rechecks = 0

    def _incomplete(self, evidence: Evidence) -> bool:
        if evidence.tool not in CORE or evidence.truncated:
            return False
        incomplete = (evidence.status in ("timeout", "missing") or
                      (evidence.status == "ok" and len(evidence.rows) < 7))
        with self.lock:
            if not incomplete or self.rechecks or self.remaining < 1:
                return False
            self.rechecks = 1
            return True

    def query(self, tool: str, parameters: dict) -> Evidence:
        # Session.query remains the single point of admission for each real read.
        return Retrying(retry=retry_if_result(self._incomplete), stop=stop_after_attempt(2),
                        retry_error_callback=lambda state: state.outcome.result())(
            super().query, tool, parameters)
