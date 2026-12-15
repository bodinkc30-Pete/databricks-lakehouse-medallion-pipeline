# NEO QA integration

Central reusable workflow and gate source pinned to b2e22066be52edfd3610a0cce9703a9dfca82e26. The unchanged repository-validation job includes notebook compilation, locked engineering, synthetic orders and telecom unit tests. The final neo-qa / qa job aggregates its result, with fail-closed behavior. This is CI only: not live Databricks runtime, security certification or deployment approval.

Telecom synthetic lab and Telecom end to end workflows remain unchanged and path-filtered; they are not covered by this unconditional gate. Requiring their checks on every PR without redesigning their triggers could block unrelated changes indefinitely. Review relevant runtime evidence when telecom files change. The temporary intentional-failure workflow has been removed from this candidate; its historical run remains available (49569712177).

Proposed main protection: require repository-validation and neo-qa / qa from GitHub Actions, strict up-to-date checks, PR-only changes and administrator enforcement. Human approval policy is separate. Verify the actual repository settings after rollout.
