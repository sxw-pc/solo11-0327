PROJECTIONS = (
    'virtual_clock',
    'queues',
    'publisher_bindings',
    'messages',
    'attempts',
    'visibility_events',
    'consumer_grants',
    'inspection_grants',
    'inspections',
    'dispositions',
    'quarantines',
    'delegations',
    'delegation_items',
    'delegation_intents',
    'delegation_attempts',
    'dispatch_evidence',
    'receipt_exchanges',
)

SCHEMA = '''

CREATE TABLE IF NOT EXISTS command_journal (
 seq INTEGER PRIMARY KEY, request_id TEXT NOT NULL UNIQUE, raw TEXT NOT NULL,
 result TEXT NOT NULL, fingerprint TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS journal_head (
 anchor INTEGER PRIMARY KEY CHECK(anchor=1), seq INTEGER NOT NULL, fingerprint TEXT
);
INSERT OR IGNORE INTO journal_head VALUES (1,0,NULL);
CREATE TABLE IF NOT EXISTS virtual_clock (
 anchor INTEGER PRIMARY KEY CHECK(anchor=1), tick INTEGER NOT NULL CHECK(tick>=0)
);
INSERT OR IGNORE INTO virtual_clock VALUES (1,0);


CREATE TABLE IF NOT EXISTS queues (
 name TEXT PRIMARY KEY, operator TEXT NOT NULL, initial_visibility INTEGER NOT NULL,
 max_visibility INTEGER NOT NULL, max_attempts INTEGER NOT NULL, retry_delay INTEGER NOT NULL,
 paused INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS publisher_bindings (
 queue TEXT REFERENCES queues(name), publisher TEXT NOT NULL, enabled INTEGER NOT NULL,
 PRIMARY KEY(queue,publisher)
);
CREATE TABLE IF NOT EXISTS messages (
 queue TEXT REFERENCES queues(name), message TEXT NOT NULL, publisher TEXT NOT NULL,
 body TEXT NOT NULL, ready_at INTEGER NOT NULL, state TEXT NOT NULL,
 cycle INTEGER NOT NULL DEFAULT 1, enqueued INTEGER NOT NULL UNIQUE,
 PRIMARY KEY(queue,message)
);
CREATE INDEX IF NOT EXISTS eligible_messages ON messages(queue,state,ready_at,enqueued);
CREATE TABLE IF NOT EXISTS attempts (
 receipt TEXT PRIMARY KEY, queue TEXT NOT NULL, message TEXT NOT NULL,
 owner TEXT NOT NULL, grant_id TEXT NOT NULL, cycle INTEGER NOT NULL, number INTEGER NOT NULL,
 offered_at INTEGER NOT NULL, expires_at INTEGER NOT NULL, revision INTEGER NOT NULL,
 state TEXT NOT NULL, closed_at INTEGER,
 FOREIGN KEY(queue,message) REFERENCES messages(queue,message), UNIQUE(queue,message,cycle,number)
);
CREATE UNIQUE INDEX IF NOT EXISTS active_receipt ON attempts(queue,message) WHERE state='active';
CREATE TABLE IF NOT EXISTS visibility_events (
 receipt TEXT REFERENCES attempts(receipt), revision INTEGER NOT NULL, tick INTEGER NOT NULL,
 old_deadline INTEGER NOT NULL, new_deadline INTEGER NOT NULL,
 PRIMARY KEY(receipt,revision)
);
CREATE TABLE IF NOT EXISTS consumer_grants (
 grant_id TEXT PRIMARY KEY, queue TEXT REFERENCES queues(name), consumer TEXT NOT NULL,
 can_dispose INTEGER NOT NULL, expires INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS inspection_grants (
 grant_id TEXT PRIMARY KEY, queue TEXT REFERENCES queues(name), inspector TEXT NOT NULL,
 include_payload INTEGER NOT NULL, expires INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS inspections (
 inspection TEXT PRIMARY KEY, receipt TEXT REFERENCES attempts(receipt),
 grant_id TEXT REFERENCES inspection_grants(grant_id), observed_at INTEGER NOT NULL,
 observed_state TEXT NOT NULL, observed_revision INTEGER NOT NULL, redacted INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dispositions (
 receipt TEXT PRIMARY KEY REFERENCES attempts(receipt), grant_id TEXT REFERENCES consumer_grants(grant_id),
 action TEXT NOT NULL, revision INTEGER NOT NULL, decided_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantines (
 queue TEXT NOT NULL, message TEXT NOT NULL, cycle INTEGER NOT NULL, reason TEXT NOT NULL,
 receipt TEXT REFERENCES attempts(receipt), quarantined_at INTEGER NOT NULL, released_at INTEGER,
 PRIMARY KEY(queue,message,cycle), FOREIGN KEY(queue,message) REFERENCES messages(queue,message)
);
CREATE TABLE IF NOT EXISTS delegations (
 delegation TEXT PRIMARY KEY, queue TEXT NOT NULL, branch TEXT NOT NULL,
 exchange TEXT NOT NULL, issued_at INTEGER NOT NULL, status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS delegation_items (
 delegation TEXT NOT NULL, queue TEXT NOT NULL, message TEXT NOT NULL, cycle INTEGER NOT NULL,
 contract TEXT NOT NULL, next_attempt INTEGER NOT NULL, status TEXT NOT NULL,
 PRIMARY KEY(delegation,queue,message)
);
CREATE TABLE IF NOT EXISTS delegation_intents (
 delegation TEXT NOT NULL, queue TEXT NOT NULL, message TEXT NOT NULL, cycle INTEGER NOT NULL,
 registered_at INTEGER NOT NULL,
 PRIMARY KEY(delegation,queue,message,cycle)
);
CREATE TABLE IF NOT EXISTS delegation_attempts (
 receipt TEXT PRIMARY KEY, delegation TEXT NOT NULL, queue TEXT NOT NULL, message TEXT NOT NULL,
 branch TEXT NOT NULL, consumer TEXT NOT NULL, grant_id TEXT NOT NULL, cycle INTEGER NOT NULL,
 number INTEGER NOT NULL, offered_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
 state TEXT NOT NULL, closed_at INTEGER, UNIQUE(queue,message,cycle,number)
);
CREATE TABLE IF NOT EXISTS dispatch_evidence (
 receipt TEXT PRIMARY KEY, delegation TEXT NOT NULL, queue TEXT NOT NULL, message TEXT NOT NULL,
 cycle INTEGER NOT NULL, number INTEGER NOT NULL, body_digest TEXT NOT NULL,
 inbox_path TEXT NOT NULL, offered_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
 imported_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS receipt_exchanges (
 receipt TEXT PRIMARY KEY, queue TEXT NOT NULL, message TEXT NOT NULL, disposition TEXT NOT NULL,
 decided_at INTEGER NOT NULL, recorded_at INTEGER NOT NULL
);

'''
