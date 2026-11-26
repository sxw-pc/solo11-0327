# Queue visibility and late receipts

An offline simulation for an operator and consumers to exercise visibility deadlines against a deterministic clock. Requires Python 3.10+ with SQLite, and no network or installation.

    python -B -m leasequeue --db demo.sqlite demo
    python -B -m leasequeue --db demo.sqlite snapshot attempts
    python -B -m leasequeue --db demo.sqlite audit
    python -B -m unittest discover -s tests -t . -v

A queue has a publisher allowlist, a visibility period, a maximum total visibility window, a per-cycle attempt budget and retry delay. The demo publishes to `mail`, extends the first receipt, redelivers at the end of its retry interval, rejects the second attempt and redrives the quarantined message. Use a fresh database for an independent run.

## Commands

Use `apply request.json` or pass a single JSON object on stdin. For example, this adds a queue to a fresh database.

    {"id":"new-mail","action":"create_queue","args":{"queue":"mail","operator":"owner","visibility":4,"maximum":12,"attempts":2,"retry_delay":2}}

- `bind_publisher` takes queue, operator, publisher and optional enabled. `publish` takes queue, publisher, message and body. The same message identity can safely be published again with the same payload and publisher.
- `grant_consumer` takes queue, operator, grant, actor, expires and optional can_dispose. `offer` takes queue, actor and grant and returns an actual receipt with a revision, body and deadline. `pause_offers` takes queue, operator and paused. In-flight attempts are unaffected by pauses.
- `extend` takes receipt, revision, actor, grant and until. A successful extension increases the revision. `advance` takes tick. Deadlines and grant expiry are exclusive and clock jumps apply expiry at each actual deadline.
- `grant_inspection` takes queue, operator, actor, grant, expires and optional include_payload. `inspect` takes actor, grant, receipt and inspection; it can observe a historical receipt and preserves its current redaction and revision in the observation.
- `dispose` takes actor, grant, receipt, revision and disposition. Complete terminates delivery; retry requeues or quarantines if exhausted; reject quarantines immediately. `redrive` requires queue, operator, message and cycle. It retains the old quarantine record and opens the next cycle.
- `revoke_grant` takes queue, operator, kind (consumer or inspection) and grant. Existing receipts remain bound to their original grants.

Identifiers are local simulation principals. `snapshot` is a database operator tool with direct read-only access to a named table, separate from the grant-limited inspection command. Regular business denials return JSON statuses and remain reproducible. An exact request ID retry returns the original outcome and conflicting reuse returns request_id_conflict. A failed audit exits with status 1. The audit checks the sequence chain, archived results and all business tables against replay. It is an integrity consistency check for a trusted local database.

