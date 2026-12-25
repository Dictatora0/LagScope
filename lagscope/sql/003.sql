-- A schema is one queue. A single policy row serializes only admission and claims.
CREATE TABLE IF NOT EXISTS queue_policy (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    max_running int NOT NULL DEFAULT 4 CHECK (max_running > 0),
    max_active int NOT NULL DEFAULT 256 CHECK (max_active >= max_running)
);
INSERT INTO queue_policy (singleton) VALUES (true) ON CONFLICT DO NOTHING;
CREATE INDEX IF NOT EXISTS leased ON jobs (lease_until) WHERE state='running';
