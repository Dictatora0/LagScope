"""PostgreSQL 14+. Each public operation owns one short transaction."""
import os
import re
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from uuid import UUID

from tenacity import RetryCallState, Retrying, wait_random_exponential

import psycopg
from psycopg_pool import ConnectionPool
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from lagscope.diagnosis import Report
from lagscope.events import WINDOW, Alert, Webhook, digest
from lagscope.recording import Recording, decode
from lagscope.telemetry import Evidence, Snapshot

SQL = Path(__file__).parent / "sql"
AVAILABLE = (SQL / "available.sql").read_text()
WAITING = f"""q.state='queued' AND q.snapshot_id IS NULL AND q.observe_until IS NOT NULL
              AND q.observe_until>statement_timestamp() AND NOT EXISTS ({AVAILABLE})"""
CLAIM = (SQL / "claim.sql").read_text().format(waiting=WAITING)
ACTIVE = "state IN ('queued','retry','running')"
FENCE = """id=%s AND holder=%s AND version=%s AND state='running'
           AND lease_until>clock_timestamp() AND deadline>clock_timestamp()"""
RETRYABLE = {"temporary", "rate_limit", "timeout", "worker_exit"}
JOB_COLUMNS = """id, incident_id, generation, state, version, holder, lease_until,
                 created_at, deadline, due, finished_at, error, snapshot_id, anchor_at, snapshot_mode"""


def baseline_key(snapshot: Snapshot) -> str | None:
    if not snapshot.scope.route or snapshot.baseline_end is None:
        return None
    prefix = [p for p in snapshot.visible() if p.t <= snapshot.baseline_end]
    if len(prefix) != 4 or any(p.t != snapshot.window[0]+i*snapshot.step for i,p in enumerate(prefix)):
        return None
    # Ignore mutable annotations, but pin every input used to establish health.
    fields = {"t","end","commit","handler","members","completed","committed_count","failed","commit_errors"}
    if isinstance(snapshot, Recording):
        return digest(["r4",snapshot.source,snapshot.step,snapshot.dense,[p.model_dump() for p in prefix]])
    return digest([snapshot.source, snapshot.step, [p.model_dump(include=fields) for p in prefix]])


def available(db, incident_id, anchor, cutoff=None):
    # A refresh may advance the decision watermark but cannot replace the original baseline.
    return db.execute(f"""SELECT chosen.id FROM
        (SELECT %s::uuid incident_id, %s::timestamptz anchor_at, %s::timestamptz observe_until) q,
        LATERAL ({AVAILABLE}) chosen""", (incident_id,anchor,cutoff)).fetchone()


def total_cost(attempts: list[dict]) -> dict:
    def total(key):
        values = [(a.get("stats") or {}).get(key) for a in attempts]
        return sum(values) if values and None not in values else None

    return {k:total(k) for k in ("rounds","tool_calls","input_tokens","output_tokens","inference_ms","tool_ms")}


class LostLease(Exception):
    """Return immediately, including when another worker is already done."""


class Overloaded(Exception):
    """No room for a new investigation. Roll back this webhook in full."""


class Busy(Exception):
    """Explicit restart while a generation is active."""


@dataclass(frozen=True)
class Claim:
    id: UUID
    holder: str
    version: int
    snapshot_id: str | None

    @property
    def token(self) -> tuple:
        return self.id, self.holder, self.version

    @property
    def attempt(self) -> str:
        return f"{self.id}/{self.version}"


def delay(version: int) -> float:
    # Only compute the delay here. PostgreSQL owns the durable retry schedule.
    state = RetryCallState(Retrying(), None, (), {})
    state.attempt_number = version
    return wait_random_exponential(multiplier=2, min=.25, max=30)(state)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Store:
    def __init__(self, clock: Callable[[], datetime] = utcnow, lease: float = 12):
        self.clock = clock
        self.lease = timedelta(seconds=lease)

        self.pool: ConnectionPool | None = None

    @staticmethod
    def _options() -> dict:
        # Private Unix socket only. Never fall back to the user's default database.
        root = Path(os.environ.get("LAGSCOPE_DB_DIR", ".rca/db")).resolve()
        schema = os.getenv("RCA_SCHEMA", "public")
        if not re.fullmatch(r"public|rca_[a-z0-9]{1,40}", schema):
            raise ValueError("invalid schema")
        options = dict(host=str(root), port=57431, user="rca", dbname="postgres",
                       connect_timeout=3, client_encoding="UTF8",
                       options=f"-c client_min_messages=warning -c statement_timeout=10000 -c timezone=UTC -c search_path={schema}")
        return dict(**options, row_factory=dict_row)

    @contextmanager
    def pooled(self):
        if self.pool is not None:
            raise RuntimeError("pool already active")
        with ConnectionPool(kwargs=self._options(), min_size=1, max_size=8, timeout=3,
                            max_waiting=48, open=False) as pool:
            self.pool = pool
            try:
                yield pool
            finally:
                self.pool = None

    def connect(self):
        if self.pool is not None:
            return self.pool.connection()
        return psycopg.connect(**self._options())

    def migrate(self) -> None:
        with self.connect() as db:
            db.execute("SELECT pg_advisory_xact_lock(782311)")
            for migration in sorted(SQL.glob("0*.sql")):
                db.execute(migration.read_text())

    def record(self, snapshot: Snapshot) -> str:
        payload = snapshot.model_dump(mode="json")
        key = digest(payload)
        with self.connect() as db:
            db.execute("""INSERT INTO snapshots(id,env,consumer_group,decision,observed_from,payload,route,
                          baseline_id,baseline_at)
                          VALUES (%s,%s,%s,to_timestamp(%s),to_timestamp(%s),%s,%s,%s,to_timestamp(%s))
                          ON CONFLICT DO NOTHING""",
                       (key, snapshot.scope.env, snapshot.scope.group, snapshot.decision,
                        snapshot.window[0], Jsonb(payload), snapshot.scope.route, baseline_key(snapshot),
                        snapshot.baseline_end))
        return key

    def snapshot(self, key: str | None) -> Snapshot | None:
        with self.connect() as db:
            row = db.execute("SELECT payload FROM snapshots WHERE id=%s", (key,)).fetchone()
            return decode(row["payload"]) if row else None

    @staticmethod
    def _schedule(db, incident: dict, generation: int, cancelled: bool = False,
                  replay: dict | None = None) -> UUID:
        anchor = incident["anchor_at"] or incident["first_at"]
        if replay is not None:
            if not replay["snapshot_id"]:
                raise ValueError("no pinned snapshot")
            key = replay["snapshot_id"]
            anchor = replay["anchor_at"]
        else:
            row = available(db, incident["id"], anchor)
            key = row["id"] if row else None
        if not cancelled:
            # Under READ COMMITTED the count MUST be a separate statement
            # after waiting on the policy row. Never hold this across inference.
            limit = db.execute("SELECT max_active FROM queue_policy FOR UPDATE").fetchone()
            if db.execute(f"SELECT count(*) AS n FROM jobs WHERE {ACTIVE}").fetchone()["n"] >= limit["max_active"]:
                raise Overloaded
        return db.execute("""INSERT INTO jobs(incident_id,generation,snapshot_id,anchor_at,
            snapshot_mode,state,error,finished_at,observe_until)
            VALUES (%s,%s,%s,%s,%s,%s,%s,CASE WHEN %s THEN clock_timestamp() END,
                    CASE WHEN %s THEN clock_timestamp()+interval '12 seconds' END)
            RETURNING id""", (incident["id"], generation, key, anchor,
                              "replay" if replay else "latest", "cancelled" if cancelled else "queued",
                              "resolved_first" if cancelled else None, cancelled, bool(incident["route"] and not key and not cancelled))).fetchone()["id"]

    @contextmanager
    def _admission(self):
        try:
            with self.connect() as db:
                yield db
        except Overloaded:
            # Count once, only after the entire intake transaction rolled back.
            with self.connect() as db:
                db.execute("UPDATE queue_counters SET overload=overload+1")
            raise

    def receive(self, body: Webhook) -> list[dict]:
        with self._admission() as db:
            # Stable lock order across mixed-group webhook batches.
            for key in sorted({a.grouping for a in body.alerts}):
                db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (key,))
            return self._receive_batch(db, body.alerts)

    def _receive_batch(self, db, alerts: list[Alert]) -> list[dict]:
        # Collapse duplicate payloads only inside this transaction. Validate every
        # delivery first, even when a duplicate has a different resolved time.
        now = self.clock()
        for a in alerts:
            if a.startsAt > now + WINDOW or (a.status == "resolved" and a.endsAt > now + WINDOW):
                raise ValueError("future event")
        keys = [a.key for a in alerts]
        remaining = Counter(keys)
        results = {}
        receipts = []
        for key, alert in zip(keys, alerts):
            if key not in results:
                results[key] = self._event(db, alert, now, remaining[key])
            remaining[key] -= 1
            row = results[key]
            receipts.append({**row, "deliveries": row["deliveries"] - remaining[key]})
        return receipts

    def _event(self, db, alert: Alert, now: datetime, deliveries: int) -> dict:
        start = alert.startsAt
        end = alert.endsAt if alert.status == "resolved" else None
        # Match lifecycle first, even after many windows. A tombstone prevents reopening.
        incident = db.execute("""SELECT i.* FROM events e JOIN incidents i ON i.id=e.incident_id
                                 WHERE cycle=%s LIMIT 1 FOR UPDATE OF i""", (alert.cycle,)).fetchone()
        if not incident:
            incident = db.execute("""SELECT * FROM incidents WHERE grouping=%s
                AND first_at<=%s AND COALESCE(closed_at,last_at+%s)>=%s
                ORDER BY (first_at<=%s) DESC, first_at DESC LIMIT 1 FOR UPDATE""",
                (alert.grouping, start + WINDOW, WINDOW, start, start)).fetchone()
        new = not incident
        if new:
            incident = db.execute("""INSERT INTO incidents(grouping,env,consumer_group,alertname,first_at,last_at,anchor_at,route)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (alert.grouping, alert.scope.env, alert.scope.group, alert.labels.alertname, start, start, start, alert.scope.route)).fetchone()
        ident = incident["id"]
        result = db.execute("""INSERT INTO events
            (event_key,cycle,incident_id,status,summary,starts_at,ends_at,first_seen,last_seen,deliveries)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT(event_key) DO UPDATE SET deliveries=events.deliveries+excluded.deliveries,
                last_seen=greatest(events.last_seen,excluded.last_seen)
            RETURNING deliveries,initial_generation,ends_at""",
            (alert.key, alert.cycle, ident, alert.status, alert.summary, start, end, now, now, deliveries)).fetchone()
        duplicate = result["deliveries"] > deliveries
        last = result["ends_at"] or start
        if not end and duplicate and not incident["closed_at"]:
            if not db.execute("SELECT 1 FROM events WHERE cycle=%s AND status='resolved'",
                              (alert.cycle,)).fetchone():
                last = now
        closed = incident["closed_at"]
        if not duplicate and (end or closed):
            # A recovery closes only its own cycle. An independent late firing
            # can reopen the incident, but never its own resolved cycle.
            closed = db.execute("""SELECT CASE WHEN NOT EXISTS (
                SELECT 1 FROM events f WHERE f.incident_id=%s AND f.status='firing'
                AND NOT EXISTS (SELECT 1 FROM events r WHERE r.cycle=f.cycle AND r.status='resolved'))
                THEN max(ends_at) END AS t FROM events WHERE incident_id=%s""",
                (ident, ident)).fetchone()["t"]
        db.execute("""UPDATE incidents SET first_at=least(first_at,%s),last_at=greatest(last_at,%s),
                      closed_at=%s WHERE id=%s""", (start, last, closed, ident))
        if new:
            job = self._schedule(db, incident, 1, cancelled=end is not None)
        else:
            previous = db.execute("""SELECT id,generation,state,error FROM jobs WHERE incident_id=%s
                AND (%s::int IS NULL OR generation=%s) ORDER BY generation DESC LIMIT 1""",
                (ident, result["initial_generation"] if duplicate else None,
                 result["initial_generation"])).fetchone()
            job, generation = previous["id"], previous["generation"]
            if (incident["closed_at"] and not closed and not duplicate
                    and previous["state"] == "cancelled" and previous["error"] == "resolved_first"):
                generation += 1
                job = self._schedule(db, dict(incident, anchor_at=start), generation)
                db.execute("UPDATE incidents SET anchor_at=%s WHERE id=%s", (start, ident))
            if not duplicate and generation != 1:
                db.execute("UPDATE events SET initial_generation=%s WHERE event_key=%s",
                           (generation, alert.key))
        return {"incident_id": ident, "job_id": job, "event": alert.key, "deliveries": result["deliveries"]}

    def restart(self, ident: UUID, mode: str = "latest") -> UUID:
        if mode not in ("latest", "replay"):
            raise ValueError("invalid mode")
        with self._admission() as db:
            # Match receive(): grouping before incident row before queue_policy.
            # A mixed batch may hold the quota while reaching its second group.
            db.execute("SELECT pg_advisory_xact_lock(hashtextextended(grouping,0)) FROM incidents WHERE id=%s",
                       (ident,))
            incident = db.execute("SELECT * FROM incidents WHERE id=%s FOR UPDATE", (ident,)).fetchone()
            if not incident:
                raise KeyError
            job = db.execute("""SELECT state,generation,snapshot_id,anchor_at FROM jobs WHERE incident_id=%s
                                ORDER BY generation DESC LIMIT 1""", (ident,)).fetchone()
            if job["state"] in ("queued", "running", "retry"):
                raise Busy
            return self._schedule(db, incident, job["generation"] + 1,
                                  replay=job if mode == "replay" else None)

    @staticmethod
    def _sweep(db) -> None:
        db.execute(f"""WITH expired AS (
              SELECT id FROM jobs WHERE {ACTIVE}
                AND (deadline<=statement_timestamp() OR
                    (due<=statement_timestamp() AND version>=max_attempts))
              ORDER BY deadline LIMIT 32 FOR UPDATE SKIP LOCKED
            ), stopped AS (
              UPDATE jobs j SET state='failed',holder=NULL,lease_until=NULL,finished_at=clock_timestamp(),
                error=CASE WHEN deadline<=clock_timestamp() THEN 'deadline' ELSE 'attempt_limit' END
              FROM expired x WHERE j.id=x.id RETURNING j.id, j.version, j.error
            ) UPDATE attempts a SET ended_at=clock_timestamp(),error=s.error
              FROM stopped s WHERE a.job_id=s.id AND a.version=s.version AND ended_at IS NULL""")

    def claim(self, holder: str) -> Claim | None:
        with self.connect() as db:
            policy = db.execute("SELECT max_running FROM queue_policy FOR UPDATE").fetchone()
            self._sweep(db)
            running = db.execute("""SELECT count(*) AS n FROM jobs WHERE state='running'
                AND lease_until>statement_timestamp() AND deadline>statement_timestamp()""").fetchone()
            if running["n"] >= policy["max_running"]:
                return None
            job = db.execute(CLAIM).fetchone()
            if not job:
                return None
            if job["state"] == "queued":
                # Pin once, before attempt 1. A delayed collector never replaces a retry's view.
                waiting = db.execute("""SELECT incident_id,anchor_at,observe_until,observe_until>clock_timestamp() AS pending
                      FROM jobs WHERE id=%s AND observe_until IS NOT NULL AND snapshot_id IS NULL""",
                                     (job["id"],)).fetchone()
                found = waiting and available(db, waiting["incident_id"], waiting["anchor_at"], waiting["observe_until"])
                if found:
                    db.execute("UPDATE jobs SET snapshot_id=%s WHERE id=%s", (found["id"], job["id"]))
                elif waiting and waiting["pending"]:
                    db.execute("UPDATE jobs SET due=clock_timestamp()+interval '250 ms' WHERE id=%s", (job["id"],))
                    return None
            if job["state"] == "running":
                db.execute("""UPDATE attempts SET ended_at=clock_timestamp(),error='lease_expired'
                              WHERE job_id=%s AND version=%s""", (job["id"], job["version"]))
            row = db.execute("""UPDATE jobs SET version=version+1, holder=%s, state='running',
                lease_until=least(deadline,statement_timestamp()+%s),
                due=least(deadline,statement_timestamp()+%s),error=NULL
                WHERE id=%s RETURNING id,holder,version,snapshot_id""",
                (holder, self.lease, self.lease, job["id"])).fetchone()
            claim = Claim(**row)
            db.execute("INSERT INTO attempts(job_id,holder,version) VALUES (%s,%s,%s)", claim.token)
            return claim

    @staticmethod
    def _lock(db, claim: Claim) -> dict:
        row = db.execute(f"SELECT * FROM jobs WHERE {FENCE} FOR UPDATE", claim.token).fetchone()
        if not row:
            raise LostLease
        return row

    def heartbeat(self, claim: Claim) -> None:
        with self.connect() as db:
            # A still-uncommitted extension can outlive the old lease. Don't
            # let a claim count the expired MVCC version as free capacity.
            db.execute("SELECT singleton FROM queue_policy FOR SHARE")
            self._lock(db, claim)
            if not db.execute(f"""UPDATE jobs SET lease_until=least(deadline,statement_timestamp()+%s),
                    due=least(deadline,statement_timestamp()+%s) WHERE {FENCE} RETURNING id""",
                    (self.lease, self.lease, *claim.token)).fetchone():
                raise LostLease

    @staticmethod
    def _append_evidence(db, claim: Claim, evidence: list[Evidence] | None) -> None:
        for item in evidence or []:
            if item.attempt != claim.attempt:
                raise ValueError("wrong attempt")
            db.execute("INSERT INTO evidence VALUES (%s,%s,%s,%s)",
                       (item.id, claim.id, claim.version, Jsonb(item.model_dump(mode="json"))))

    def progress(self, claim: Claim, stage: str, evidence: list[Evidence] | None = None) -> None:
        with self.connect() as db:
            self._lock(db, claim)
            self._append_evidence(db, claim, evidence)
            if not db.execute(f"""UPDATE attempts SET progress=%s WHERE job_id=%s AND version=%s
                AND EXISTS (SELECT 1 FROM jobs WHERE {FENCE}) RETURNING job_id""",
                (stage, claim.id, claim.version, *claim.token)).fetchone():
                raise LostLease

    def publish(self, claim: Claim, report: Report, stats: dict) -> None:
        with self.connect() as db:
            self._lock(db, claim)
            rows = db.execute("SELECT id FROM evidence WHERE job_id=%s AND version=%s",
                              (claim.id, claim.version)).fetchall()
            cited = set(report.refs)
            for c in report.candidates:
                cited.update(c.support + c.against)
            if not cited <= {r["id"] for r in rows} or (report.state == "confirmed" and not cited):
                raise ValueError("foreign evidence")
            db.execute("INSERT INTO reports VALUES (%s,%s,%s)",
                       (claim.id, claim.version, Jsonb(report.model_dump(mode="json"))))
            db.execute("""UPDATE attempts SET progress='published',ended_at=clock_timestamp(),stats=%s
                          WHERE job_id=%s AND version=%s""", (Jsonb(stats), claim.id, claim.version))
            if not db.execute(f"""UPDATE jobs SET state='succeeded',holder=NULL,lease_until=NULL,
                        finished_at=clock_timestamp() WHERE {FENCE} RETURNING id""", claim.token).fetchone():
                raise LostLease

    def published(self, claim: Claim) -> bool:
        # Resolve an ambiguous COMMIT without adopting another attempt's token.
        with self.connect() as db:
            return bool(db.execute("""SELECT 1 FROM reports r JOIN attempts a USING(job_id,version)
                JOIN jobs j ON j.id=r.job_id AND j.version=r.version
                WHERE j.id=%s AND a.holder=%s AND a.version=%s AND j.state='succeeded'""",
                claim.token).fetchone())

    def ready(self) -> None:
        with self.connect() as db:
            if not db.execute("SELECT max_running FROM queue_policy").fetchone():
                raise psycopg.OperationalError("missing queue policy")

    def metrics(self) -> str:
        with self.connect() as db:
            rows = db.execute("""SELECT state,count(*) AS n,
                    count(*) FILTER (WHERE lease_until>statement_timestamp()
                        AND deadline>statement_timestamp()) AS leased,
                    max(extract(epoch FROM statement_timestamp()-created_at)) AS age
                    FROM jobs GROUP BY state""").fetchall()
            policy = db.execute("SELECT max_running,max_active FROM queue_policy").fetchone()
            backlog = db.execute(f"""SELECT count(*) FILTER (WHERE waiting) waiting_observation,
                count(*) FILTER (WHERE NOT waiting AND due<=statement_timestamp()) runnable
                FROM (SELECT due, ({WAITING}) waiting FROM jobs q WHERE {ACTIVE}
                      AND version<max_attempts AND deadline>statement_timestamp()) eligible""").fetchone()
            totals = db.execute("""SELECT overload, (SELECT count(*) FROM attempts
                                 WHERE error='lease_expired') lease_takeover FROM queue_counters""").fetchone()
        states = {r["state"]: r for r in rows}
        lines = ["# TYPE rca_jobs gauge"]
        for state in ("queued", "running", "retry", "succeeded", "failed", "cancelled"):
            lines.append(f'rca_jobs{{state="{state}"}} {states.get(state, {}).get("n", 0)}')
        oldest = max(0, *(states.get(k, {}).get("age", 0) for k in ("retry", "queued")))
        values = dict(active_leases=states.get("running", {}).get("leased", 0),
                      oldest_waiting_seconds=oldest, **policy, **backlog)
        for key, value in values.items():
            lines.extend([f"# TYPE rca_{key} gauge", f"rca_{key} {value}"])
        for key, value in totals.items():
            lines.extend([f"# TYPE rca_{key}_total counter", f"rca_{key}_total {value}"])
        return "\n".join(lines) + "\n"

    def fail(self, claim: Claim, error: str, *, evidence: list[Evidence] | None = None,
             stats: dict | None = None) -> None:
        with self.connect() as db:
            job = self._lock(db, claim)
            self._append_evidence(db, claim, evidence)
            retry = error in RETRYABLE and claim.version < job["max_attempts"]
            wait = timedelta(seconds=delay(claim.version))
            db.execute("""UPDATE attempts SET ended_at=clock_timestamp(),error=%s,stats=%s
                          WHERE job_id=%s AND version=%s""",
                       (error, Jsonb(stats) if stats is not None else None, claim.id, claim.version))
            if not db.execute(f"""UPDATE jobs SET error=%s,holder=NULL,lease_until=NULL,
                    state=CASE WHEN %s THEN 'retry' ELSE 'failed' END,
                    due=least(deadline,clock_timestamp()+%s),
                    finished_at=CASE WHEN %s THEN NULL ELSE clock_timestamp() END
                    WHERE {FENCE} RETURNING id""", (error, retry, wait, retry, *claim.token)).fetchone():
                raise LostLease

    def cancel(self, ident: UUID) -> bool:
        with self.connect() as db:
            row = db.execute(f"""UPDATE jobs SET state='cancelled',holder=NULL,lease_until=NULL,
                finished_at=clock_timestamp() WHERE id=%s AND {ACTIVE} RETURNING version""", (ident,)).fetchone()
            if row:
                db.execute("""UPDATE attempts SET ended_at=clock_timestamp(),error='cancelled'
                    WHERE job_id=%s AND version=%s AND ended_at IS NULL""", (ident, row["version"]))
            return bool(row)

    def incidents(self, offset: int, limit: int, ident: UUID | None = None) -> list[dict]:
        with self.connect() as db:
            return db.execute("""SELECT i.*, (SELECT count(*) FROM events WHERE incident_id=i.id) events,
                (SELECT sum(deliveries)::bigint FROM events WHERE incident_id=i.id) deliveries,
                (SELECT count(*) FROM jobs WHERE incident_id=i.id) investigations,
                (SELECT sum(version) FROM jobs WHERE incident_id=i.id) executions
                FROM incidents i WHERE (%s::uuid IS NULL OR i.id=%s)
                ORDER BY created_at DESC,id LIMIT %s OFFSET %s""", (ident, ident, limit, offset)).fetchall()

    def details(self, ident: UUID, offset: int, limit: int) -> dict:
        rows = self.incidents(0, 1, ident)
        if not rows:
            raise KeyError
        with self.connect() as db:
            jobs = db.execute(f"""SELECT {JOB_COLUMNS},
                (SELECT body#>>'{{investigation,peak}}' FROM reports WHERE job_id=jobs.id) AS peak,
                (SELECT body#>>'{{investigation,drained}}' FROM reports WHERE job_id=jobs.id) AS drained
                FROM jobs WHERE incident_id=%s
                ORDER BY generation DESC LIMIT %s OFFSET %s""", (ident, limit, offset)).fetchall()
            events = db.execute("""SELECT * FROM events WHERE incident_id=%s
                ORDER BY starts_at,event_key LIMIT %s OFFSET %s""", (ident, limit, offset)).fetchall()
            return {**rows[0], "jobs": jobs, "notifications": events}

    def job(self, ident: UUID) -> dict:
        with self.connect() as db:
            # A concurrent publication must not pair a running job with a finished report.
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            result = db.execute(f"SELECT {JOB_COLUMNS} FROM jobs WHERE id=%s", (ident,)).fetchone()
            if not result:
                raise KeyError
            window = db.execute("""SELECT s.observed_from AS window_start,s.decision AS window_end,
                    s.baseline_id,s.baseline_at,s.recorded_at,s.payload->>'source' AS observation_source,
                    s.decision AS decision_at, i.first_at AS first_event_at, i.created_at AS detected_at,
                    (s.id IS NULL OR i.first_at<s.observed_from OR EXISTS (
                        SELECT 1 FROM events e WHERE e.incident_id=i.id AND e.starts_at>s.decision
                    )) AS partial_window FROM incidents i LEFT JOIN snapshots s ON s.id=%s
                    WHERE i.id=%s""", (result["snapshot_id"], result["incident_id"])).fetchone()
            result.update(window)
            attempts = db.execute("""SELECT * FROM attempts WHERE job_id=%s ORDER BY version""",
                                  (ident,)).fetchall()
            evidence = db.execute("""SELECT body FROM evidence WHERE job_id=%s
                ORDER BY version,body->>'collected'""", (ident,)).fetchall()
            report = db.execute("SELECT body,version FROM reports WHERE job_id=%s", (ident,)).fetchone()
            latest = f"{ident}/{result['version']}"
            timeline = [r["body"] for r in evidence]
            for a in attempts:
                a["evidence_ids"] = [e["id"] for e in timeline
                                     if e["attempt"] == f"{ident}/{a['version']}"]
            def elapsed(start: datetime, end: datetime | None) -> float | None:
                return (end - start).total_seconds()*1000 if end else None

            return {**result, "attempts": attempts, "total_cost":total_cost(attempts),
                    "evidence": [e for e in timeline if e["attempt"] == latest],
                    "queue_ms": elapsed(result["created_at"], attempts[0]["started_at"]) if attempts else None,
                    "end_to_end_ms": elapsed(result["created_at"], result["finished_at"]),
                    "retries": max(0, result["version"] - 1),
                    "report": report["body"] if report else None}

    def evidence(self, ident: UUID, ref: str) -> dict:
        with self.connect() as db:
            row = db.execute("SELECT body FROM evidence WHERE job_id=%s AND id=%s",
                             (ident, ref)).fetchone()
            if not row:
                raise KeyError
            return row["body"]
