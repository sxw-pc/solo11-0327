import json

from .authority import check
from .delivery import live_attempt, receipt_row, release
from .intake import operator_queue
from .storage import (clock, digest, exchange_path, identifier, integer, one,
                      read_json_file, require, write_json_file)


def inspect(db, args):
    attempt = receipt_row(db, args.get('receipt'))
    grant = check(db, args, 'inspection', attempt['queue'])
    key = identifier(args.get('inspection'), 'inspection')
    prior = one(db, 'SELECT 1 FROM inspections WHERE inspection=?', (key,))
    require(prior is None, 'inspection_exists')
    tick = clock(db)
    summary = {'receipt': attempt['receipt'], 'state': attempt['state'], 'revision': attempt['revision'],
               'message': attempt['message'], 'cycle': attempt['cycle'], 'attempt': attempt['number'],
               'observed_at': tick, 'redacted': not grant['include_payload']}
    if grant['include_payload']:
        message = one(db, 'SELECT body FROM messages WHERE queue=? AND message=?', (attempt['queue'], attempt['message']))
        summary['body'] = json.loads(message['body'])
    db.execute('INSERT INTO inspections VALUES (?,?,?,?,?,?,?)',
               (key, attempt['receipt'], grant['grant_id'], tick, attempt['state'], attempt['revision'], summary['redacted']))
    return {'status': 'receipt_inspected', **summary}


def dispose(db, args):
    choice = args.get('disposition')
    require(choice in ('complete', 'retry', 'reject'), 'invalid_disposition')
    attempt = live_attempt(db, args, destructive=True)
    tick = clock(db)
    state = {'complete': 'completed', 'retry': 'released', 'reject': 'rejected'}[choice]
    db.execute('UPDATE attempts SET state=?, closed_at=? WHERE receipt=?', (state, tick, attempt['receipt']))
    db.execute('INSERT INTO dispositions VALUES (?,?,?,?,?)',
               (attempt['receipt'], attempt['grant_id'], choice, attempt['revision'], tick))
    if choice == 'complete':
        db.execute("UPDATE messages SET state='completed' WHERE queue=? AND message=?", (attempt['queue'], attempt['message']))
        return {'status': state, 'message_state': 'completed', 'receipt': attempt['receipt']}
    return {'status': state, 'receipt': attempt['receipt'], **release(db, attempt, state, tick)}


def redrive(db, args):
    queue = operator_queue(db, args)
    message = identifier(args.get('message'), 'message')
    key = (queue['name'], message)
    current = one(db, 'SELECT cycle,state FROM messages WHERE queue=? AND message=?', key)
    require(current and current['state'] == 'quarantined', 'not_quarantined')
    require(type(args.get('cycle')) is int and args['cycle'] == current['cycle'], 'quarantine_cycle_mismatch')
    tick = clock(db)
    db.execute('UPDATE quarantines SET released_at=? WHERE queue=? AND message=? AND cycle=?', (tick, *key, current['cycle']))
    db.execute("UPDATE messages SET state='ready',cycle=cycle+1,ready_at=? WHERE queue=? AND message=?", (tick, *key))
    return {'status': 'redriven', 'message': message, 'cycle': current['cycle'] + 1}


def _delegation_attempt(db, args):
    token = identifier(args.get('receipt'), 'receipt')
    attempt = one(db, 'SELECT * FROM delegation_attempts WHERE receipt=?', (token,))
    require(attempt is not None, 'unknown_delegated_receipt')
    record = one(db, 'SELECT * FROM delegations WHERE delegation=?', (attempt['delegation'],))
    require(record is not None and record['status'] == 'active', 'delegation_inactive')
    grant = check(db, args, 'consumer', attempt['queue'])
    require(attempt['consumer'] == grant['consumer'] and attempt['grant_id'] == grant['grant_id'],
            'receipt_owner_mismatch')
    require(attempt['state'] == 'active' and clock(db) < attempt['expires_at'],
            'receipt_not_current', receipt_state=attempt['state'])
    revision = integer(args.get('revision'), 'revision', 1)
    require(revision == 1, 'stale_revision', current_revision=1)
    return attempt


def delegated_dispose(db, args):
    """Branch settles a receipt it actually dispatched and leaves a receipt JSON in the exchange."""
    choice = args.get('disposition')
    require(choice in ('complete', 'retry', 'reject'), 'invalid_disposition')
    attempt = _delegation_attempt(db, args)
    tick = clock(db)
    state = {'complete': 'completed', 'retry': 'released', 'reject': 'rejected'}[choice]
    db.execute('UPDATE delegation_attempts SET state=?, closed_at=? WHERE receipt=?',
               (state, tick, attempt['receipt']))
    record = one(db, 'SELECT * FROM delegations WHERE delegation=?', (attempt['delegation'],))
    exchange = {'receipt': attempt['receipt'], 'delegation': attempt['delegation'],
                'queue': attempt['queue'], 'message': attempt['message'], 'cycle': attempt['cycle'],
                'attempt': attempt['number'], 'disposition': choice, 'decided_at': tick}
    path = exchange_path(record['exchange'], 'receipts', f"{attempt['receipt']}.json")
    write_json_file(path, exchange)
    return {'status': state, 'receipt': attempt['receipt'], 'disposition': choice, 'exchange': str(path)}


def return_delegation(db, args):
    """Branch returns a delegation batch, stating per item whether a real dispatch happened.

    The branch's own delegation_attempts rows are the check against stale materials: an item whose
    dispatch was only prepared (or never sent) is returned as not_dispatched.
    """
    delegation = identifier(args.get('delegation'), 'delegation')
    record = one(db, 'SELECT * FROM delegations WHERE delegation=?', (delegation,))
    require(record is not None and record['status'] == 'active', 'delegation_inactive')
    items = db.execute('SELECT * FROM delegation_items WHERE delegation=? ORDER BY message', (delegation,)).fetchall()
    manifest_items = []
    for item in items:
        dispatched = db.execute(
            "SELECT count(*) FROM delegation_attempts WHERE delegation=? AND queue=? AND message=? "
            "AND cycle=? AND number=?",
            (delegation, item['queue'], item['message'], item['cycle'], item['next_attempt'])).fetchone()[0] > 0
        manifest_items.append({'message': item['message'], 'cycle': item['cycle'],
                               'contract': item['contract'], 'dispatched': bool(dispatched)})
    tick = clock(db)
    db.execute("UPDATE delegations SET status='returned' WHERE delegation=?", (delegation,))
    db.execute("UPDATE delegation_items SET status='returned' WHERE delegation=?", (delegation,))
    # Returning the delegation withdraws the branch's own consumer authority; any receipt arriving
    # afterwards is stale and can no longer be disposed under that grant.
    db.execute('UPDATE consumer_grants SET revoked=1 WHERE queue=?', (record['queue'],))
    manifest = {'delegation': delegation, 'queue': record['queue'], 'branch': record['branch'],
                'returned_at': tick, 'items': manifest_items}
    path = exchange_path(record['exchange'], 'returns', f'{delegation}.json')
    write_json_file(path, manifest)
    return {'status': 'delegation_returned', 'delegation': delegation, 'items': manifest_items,
            'manifest': str(path)}


def _origin_item(db, delegation, message):
    record = one(db, 'SELECT * FROM delegations WHERE delegation=?', (delegation,))
    require(record is not None, 'unknown_delegation')
    item = one(db, 'SELECT * FROM delegation_items WHERE delegation=? AND message=?', (delegation, message))
    require(item is not None, 'unknown_delegation_item')
    return record, item


def import_dispatch_evidence(db, args):
    """Original queue admits a branch dispatch as its own real attempt, backed by evidence JSON."""
    delegation = identifier(args.get('delegation'), 'delegation')
    message = identifier(args.get('message'), 'message')
    record, item = _origin_item(db, delegation, message)
    require(item['contract'] == 'autonomous', 'preparatory_contract_blocks_branch_dispatch')
    token = identifier(args.get('receipt'), 'receipt')
    if one(db, 'SELECT 1 FROM dispatch_evidence WHERE receipt=?', (token,)):
        return {'status': 'evidence_duplicate', 'receipt': token}
    evidence = read_json_file(exchange_path(record['exchange'], 'dispatch', f'{token}.json'))
    require(evidence.get('delegation') == delegation and evidence.get('queue') == item['queue']
            and evidence.get('message') == message and evidence.get('cycle') == item['cycle']
            and evidence.get('attempt') == item['next_attempt'] and evidence.get('receipt') == token,
            'evidence_mismatch')
    stored = one(db, 'SELECT body FROM messages WHERE queue=? AND message=?', (item['queue'], message))
    require(evidence.get('body_digest') == digest(json.loads(stored['body'])), 'evidence_body_mismatch')
    require(one(db, 'SELECT 1 FROM attempts WHERE receipt=?', (token,)) is None, 'attempt_exists')
    tick = clock(db)
    db.execute('INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?,?,1,?,NULL)',
               (token, item['queue'], message, evidence['consumer'],
                f"delegation:{delegation}", item['cycle'], item['next_attempt'],
                evidence['offered_at'], evidence['expires_at'], 'active'))
    db.execute("UPDATE messages SET state='leased' WHERE queue=? AND message=?", (item['queue'], message))
    db.execute('INSERT INTO dispatch_evidence VALUES (?,?,?,?,?,?,?,?,?,?,?)',
               (token, delegation, item['queue'], message, item['cycle'], item['next_attempt'],
                evidence['body_digest'], evidence['inbox'], evidence['offered_at'],
                evidence['expires_at'], tick))
    return {'status': 'dispatch_imported', 'receipt': token, 'message': message,
            'attempt': item['next_attempt'], 'expires_at': evidence['expires_at']}


def _reclaim_item(db, item, tick):
    queue = one(db, 'SELECT * FROM queues WHERE name=?', (item['queue'],))
    # Reclaimed work keeps the original queue's own scheduling: ready now, visibility from a fresh offer.
    db.execute("UPDATE messages SET state='ready', ready_at=? WHERE queue=? AND message=?",
               (tick, item['queue'], item['message']))
    return {'message': item['message'], 'reclaimed': True, 'ready_at': tick,
            'retry_delay': queue['retry_delay']}


def import_return(db, args):
    """Original queue reconciles a returned manifest against real evidence on disk."""
    delegation = identifier(args.get('delegation'), 'delegation')
    record, item_rows = _origin_item(db, delegation, identifier(args.get('message'), 'message'))
    manifest = read_json_file(exchange_path(record['exchange'], 'returns', f'{delegation}.json'))
    require(manifest.get('delegation') == delegation and manifest.get('queue') == record['queue'],
            'return_manifest_mismatch')
    entry = next((candidate for candidate in manifest['items']
                  if candidate['message'] == item_rows['message']), None)
    require(entry is not None and entry['cycle'] == item_rows['cycle'], 'return_manifest_mismatch')
    if item_rows['status'] != 'leased':
        # Already reconciled (evidence acknowledged, reclaimed, or settled via a real receipt exchange).
        return {'status': 'return_already_recorded', 'delegation': delegation,
                'message': item_rows['message'], 'item_state': item_rows['status']}
    tick = clock(db)
    if entry['dispatched']:
        evidence = one(db, 'SELECT * FROM dispatch_evidence WHERE delegation=? AND queue=? AND message=?',
                       (delegation, item_rows['queue'], item_rows['message']))
        require(evidence is not None, 'dispatch_evidence_missing')
        require(one(db, 'SELECT 1 FROM attempts WHERE receipt=?', (evidence['receipt'],)) is not None,
                'dispatch_evidence_missing')
        db.execute("UPDATE delegation_items SET status='dispatched' WHERE delegation=? AND queue=? AND message=?",
                   (delegation, item_rows['queue'], item_rows['message']))
        result = {'status': 'delegated_dispatch_acknowledged', 'delegation': delegation,
                  'message': item_rows['message'], 'receipt': evidence['receipt'],
                  'attempt': evidence['number']}
    else:
        result = {'status': 'delegation_reclaimed', **_reclaim_item(db, item_rows, tick)}
        db.execute("UPDATE delegation_items SET status='reclaimed' WHERE delegation=? AND queue=? AND message=?",
                   (delegation, item_rows['queue'], item_rows['message']))
    remaining = db.execute("SELECT count(*) FROM delegation_items WHERE delegation=? AND status='leased'",
                           (delegation,)).fetchone()[0]
    if remaining == 0:
        db.execute("UPDATE delegations SET status='returned' WHERE delegation=?", (delegation,))
    return result


def import_receipt(db, args):
    """Original queue closes a delegated attempt from a branch receipt exchange."""
    delegation = identifier(args.get('delegation'), 'delegation')
    message = identifier(args.get('message'), 'message')
    record, item = _origin_item(db, delegation, message)
    token = identifier(args.get('receipt'), 'receipt')
    exchange = read_json_file(exchange_path(record['exchange'], 'receipts', f'{token}.json'))
    require(exchange.get('delegation') == delegation and exchange.get('queue') == item['queue']
            and exchange.get('message') == message and exchange.get('receipt') == token,
            'receipt_exchange_mismatch')
    require(exchange.get('disposition') in ('complete', 'retry', 'reject'), 'invalid_disposition')
    if one(db, 'SELECT 1 FROM receipt_exchanges WHERE receipt=?', (token,)):
        return {'status': 'receipt_duplicate', 'receipt': token}
    attempt = one(db, 'SELECT * FROM attempts WHERE receipt=?', (token,))
    require(attempt is not None, 'dispatch_evidence_missing')
    # A receipt can only settle its own live attempt. Once visibility expired (or another attempt
    # superseded it), a late receipt must neither complete the message nor spend another attempt.
    require(attempt['state'] == 'active', 'receipt_not_current', receipt_state=attempt['state'])
    current = one(db, 'SELECT state FROM messages WHERE queue=? AND message=?', (item['queue'], message))
    require(current['state'] != 'completed', 'message_already_settled')
    tick = clock(db)
    db.execute('INSERT INTO receipt_exchanges VALUES (?,?,?,?,?,?)',
               (token, item['queue'], message, exchange['disposition'], exchange['decided_at'], tick))
    if exchange['disposition'] == 'complete':
        # A late receipt for an already settled message must never restore it or spend another attempt.
        db.execute("UPDATE attempts SET state='completed', closed_at=? WHERE receipt=?",
                   (exchange['decided_at'], token))
        db.execute("UPDATE messages SET state='completed' WHERE queue=? AND message=?", (item['queue'], message))
        db.execute("UPDATE delegation_items SET status='completed' WHERE delegation=? AND queue=? AND message=?",
                   (delegation, item['queue'], message))
        return {'status': 'completed', 'message_state': 'completed', 'receipt': token}
    # Retry/reject receipts follow the same release path as a local disposition, using the original clock.
    db.execute("UPDATE attempts SET state=?, closed_at=? WHERE receipt=?",
               ('rejected' if exchange['disposition'] == 'reject' else 'released',
                exchange['decided_at'], token))
    released = release(db, attempt, exchange['disposition'], exchange['decided_at'])
    db.execute("UPDATE delegation_items SET status='reclaimed' WHERE delegation=? AND queue=? AND message=?",
               (delegation, item['queue'], message))
    return {'status': 'receipt_recorded', 'receipt': token, **released}
