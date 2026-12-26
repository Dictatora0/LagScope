SELECT s.id FROM incidents i JOIN snapshots s
  ON s.env=i.env AND s.consumer_group=i.consumer_group AND s.route=i.route
WHERE i.id=q.incident_id AND s.observed_from<=q.anchor_at AND s.decision>=q.anchor_at
  AND s.decision<=statement_timestamp() AND s.recorded_at<=coalesce(q.observe_until,statement_timestamp())
  AND (i.route='' OR (s.baseline_at<q.anchor_at AND s.baseline_id=coalesce((
    SELECT b.baseline_id FROM jobs j JOIN snapshots b ON b.id=j.snapshot_id
    WHERE j.incident_id=i.id AND b.baseline_id IS NOT NULL
    ORDER BY generation LIMIT 1),s.baseline_id)))
ORDER BY s.decision DESC,s.recorded_at DESC,s.id LIMIT 1
