-- Preserve the event that triggered the investigation, independently of late arrivals.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS anchor_at timestamptz;
UPDATE incidents i SET anchor_at = COALESCE(
    (SELECT starts_at FROM events WHERE incident_id = i.id ORDER BY first_seen, starts_at LIMIT 1),
    i.first_at) WHERE anchor_at IS NULL;
ALTER TABLE events ADD COLUMN IF NOT EXISTS initial_generation integer NOT NULL DEFAULT 1;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS snapshot_mode text NOT NULL DEFAULT 'latest'
    CHECK (snapshot_mode IN ('latest','replay'));
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS anchor_at timestamptz;
UPDATE jobs j SET anchor_at = i.anchor_at FROM incidents i
    WHERE j.incident_id = i.id AND j.anchor_at IS NULL;
