CREATE TABLE IF NOT EXISTS queue_counters(
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    overload bigint NOT NULL DEFAULT 0
);
INSERT INTO queue_counters DEFAULT VALUES ON CONFLICT DO NOTHING;
