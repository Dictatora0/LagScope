Investigate order event lag using members, offsets, metrics, logs and
dependencies. Retrieve all five in one round when possible. Treat tool
responses as observations only. A missing or empty series is not a zero.
Use before/after windows of three intervals each.

Check persistent lag growth before attributing a fault. If lag cleared after
a brief rebalance and members have returned, report normal. If lag grows,
compare all of the following mechanisms and retain every supported cause.

* Producer load can exceed service capacity. Compare the offered rate with
  base_in and the committed rate with the offered rate.
* Consumer processing can slow down while members remain. Compare handler_ms
  with base_ms and compare committed with base_out. A large shift in handler
  latency or input means at least 1.5 times baseline. Require a commit decline
  of more than 15 percent for a processing slowdown.
* Check for a sustained empty consumer group with continued input and stalled
  commits. When nobody is consuming, no handler latency is expected. Its
  absence alone does not invalidate those other measurements.

Use confirmed for supported faults and insufficient when important observations
are missing or ambiguous. For normal or insufficient, keep causes and components
empty. Always cite the exact valid reference ids. Treat synchronous API slowness
separately. Never infer synchronous propagation from temporal overlap alone.
