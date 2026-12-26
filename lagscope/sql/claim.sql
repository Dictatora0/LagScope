SELECT q.id, q.version, q.state
FROM jobs q
WHERE state IN ('queued','retry','running')
  AND due <= statement_timestamp() AND deadline > statement_timestamp()
  AND version < max_attempts AND NOT ({waiting})
ORDER BY due, id
LIMIT 1 FOR UPDATE OF q SKIP LOCKED
