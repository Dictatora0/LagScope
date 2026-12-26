SELECT id, version, state
FROM jobs
WHERE state IN ('queued','retry','running')
  AND due <= statement_timestamp() AND deadline > statement_timestamp()
  AND version < max_attempts
ORDER BY due, id
LIMIT 1 FOR UPDATE SKIP LOCKED
