CREATE TABLE IF NOT EXISTS snapshots (
    id text PRIMARY KEY, env text NOT NULL, consumer_group text NOT NULL,
    decision timestamptz NOT NULL, observed_from timestamptz NOT NULL, payload jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS snapshot_scope ON snapshots (env, consumer_group, decision DESC);

CREATE TABLE IF NOT EXISTS incidents (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    grouping text NOT NULL, env text NOT NULL, consumer_group text NOT NULL, alertname text NOT NULL,
    first_at timestamptz NOT NULL, last_at timestamptz NOT NULL, closed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS incident_key ON incidents (grouping, last_at DESC);

CREATE TABLE IF NOT EXISTS events (
    event_key text PRIMARY KEY, cycle text NOT NULL, incident_id uuid NOT NULL REFERENCES incidents,
    status text NOT NULL CHECK (status IN ('firing','resolved')), summary text NOT NULL,
    starts_at timestamptz NOT NULL, ends_at timestamptz, deliveries bigint NOT NULL DEFAULT 1,
    first_seen timestamptz NOT NULL, last_seen timestamptz NOT NULL,
    UNIQUE (cycle, status)
);
CREATE INDEX IF NOT EXISTS incident_events ON events (incident_id, starts_at);

CREATE TABLE IF NOT EXISTS jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(), incident_id uuid NOT NULL REFERENCES incidents,
    snapshot_id text REFERENCES snapshots, generation int NOT NULL,
    state text NOT NULL DEFAULT 'queued' CHECK (state IN
        ('queued','running','retry','succeeded','failed','cancelled')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    deadline timestamptz NOT NULL DEFAULT clock_timestamp() + interval '120 seconds',
    due timestamptz NOT NULL DEFAULT clock_timestamp(), lease_until timestamptz,
    holder text, version int NOT NULL DEFAULT 0, max_attempts int NOT NULL DEFAULT 3,
    error text, finished_at timestamptz, UNIQUE (incident_id, generation),
    CHECK ((state = 'running') = (holder IS NOT NULL AND lease_until IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS runnable ON jobs (due,id)
    WHERE state IN ('queued','retry','running');
CREATE INDEX IF NOT EXISTS deadlines ON jobs (deadline)
    WHERE state IN ('queued','retry','running');

CREATE TABLE IF NOT EXISTS attempts (
    job_id uuid NOT NULL REFERENCES jobs, version int NOT NULL, holder text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(), ended_at timestamptz,
    progress text NOT NULL DEFAULT 'claimed', error text, stats jsonb,
    PRIMARY KEY (job_id, version)
);
CREATE TABLE IF NOT EXISTS evidence (
    id text PRIMARY KEY, job_id uuid NOT NULL, version int NOT NULL, body jsonb NOT NULL,
    FOREIGN KEY (job_id, version) REFERENCES attempts
);
CREATE INDEX IF NOT EXISTS attempt_evidence ON evidence(job_id, version);
CREATE TABLE IF NOT EXISTS reports (
    job_id uuid PRIMARY KEY, version int NOT NULL, body jsonb NOT NULL,
    FOREIGN KEY (job_id, version) REFERENCES attempts
);
