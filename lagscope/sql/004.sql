-- Existing scope-less rows stay in the legacy namespace.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS route text NOT NULL DEFAULT '';
ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS route text NOT NULL DEFAULT '';
ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS recorded_at timestamptz NOT NULL DEFAULT clock_timestamp();
CREATE INDEX IF NOT EXISTS scoped_recent ON snapshots(env,consumer_group,route,decision DESC,recorded_at DESC);
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS observe_until timestamptz;
ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS baseline_id text;
ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS baseline_at timestamptz;
