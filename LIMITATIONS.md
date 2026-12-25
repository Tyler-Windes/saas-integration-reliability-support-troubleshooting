# Limitations

- This is a synthetic local work sample. The services, accounts, events, traces, failures, and incident narratives are fictional and contain no personal data.
- The FastAPI services and SQLite stores are mocks, not replicas of a real CRM, support platform, customer environment, or production architecture.
- The reference harness creates temporary local keys in memory. Separate service processes can read their test configuration from the environment. These fixtures do not demonstrate production authentication.
- Retry, dead-letter, replay, mismatch, and reconciliation behavior is deterministic fault-injection evidence, not a production reliability, availability, or service-level result.
- Each service uses its own SQLite connection and lock. The recovery receipt and closure share a transaction in the state service. Source, state and target writes do not share a transaction. The exercise assumes one orchestrator, a fresh correlation ID per delivery and disposable test databases. It stops for review when an outcome is uncertain.
- The proof does not establish scale, load capacity, security posture, adoption, savings, customer impact, or operational performance.
- The Python reference orchestrator is the only executed workflow authority.
- n8n was not executed. The JSON workflow is an unexecuted structural draft and must not be treated as proof of n8n proficiency.
- No live endpoint, external SaaS account, customer system, or production data is required or represented.

