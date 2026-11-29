import json

from .authority import check
from .intake import queue_row
from .storage import (canonical, clock, digest, exchange_path, exchange_root, identifier, integer,
                      one, read_json_file, require, rows, write_inbox_file, write_json_file)


def receipt_row(db, token):
    token = identifier(token, 'receipt')
    attempt = one(db, 'SELECT * FROM attempts WHERE receipt=?', (token,))
    require(attempt is not None, 'unknown_receipt')
    return attempt


def live_attempt(db, args, *, destructive=False):
    attempt = receipt_row(db, args.get('receipt'))
    grant = check(db, args, 'consumer', attempt['queue'])
    require(not destructive or grant['can_dispose'], 'disposition_scope_required')
    require(attempt['owner'] == grant['consumer'] and attempt['grant_id'] == grant['grant_id'], 'receipt_owner_mismatch')
    require(attempt['state'] == 'active' and clock(db) < attempt['expires_at'],
            'receipt_not_current', receipt_state=attempt['state'])
    revision = integer(args.get('revision'), 'revision', 1)
    require(revision == attempt['revision'], 'stale_revision', current_revision=attempt['revision'])
    return attempt


def delegated_receipt(queue, message, cycle, number):
    return digest([queue, message, cycle, number])[:32]


def independent_lease(db, queue, message):
    return one(
        db,
        'SELECT di.* FROM delegation_items di JOIN delegations d ON d.delegation=di.delegation '
        "WHERE di.queue=? AND di.message=? AND di.contract='autonomous' AND di.status='leased' "
        "AND d.status='active' ORDER BY di.delegation LIMIT 1",
        (queue, message))


def offer(db, args):
    queue = queue_row(db, args.get('queue'))
    grant = check(db, args, 'consumer', queue['name'])
    require(not queue['paused'], 'offers_paused')
    tick = clock(db)
    message = one(db, 'SELECT * FROM messages WHERE queue=? AND state=? AND ready_at<=? '
                      'AND NOT EXISTS (SELECT 1 FROM delegation_items di JOIN delegations d '
                      'ON d.delegation=di.delegation WHERE di.queue=messages.queue '
                      "AND di.message=messages.message AND di.contract='autonomous' "
                      "AND di.status='leased' AND d.status='active') "
                      'ORDER BY ready_at,enqueued LIMIT 1', (queue['name'], 'ready', tick))
    if message is None:
        future = one(db, "SELECT min(ready_at) AS tick FROM messages WHERE queue=? AND state='ready'", (queue['name'],))
        return {'status': 'nothing_visible', 'next_ready_at': future['tick']}
    attempt = db.execute('SELECT count(*)+1 FROM attempts WHERE queue=? AND message=? AND cycle=?',
                         (queue['name'], message['message'], message['cycle'])).fetchone()[0]
    token = delegated_receipt(queue['name'], message['message'], message['cycle'], attempt)
    expires = tick + queue['initial_visibility']
    db.execute('INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?,?,1,?,NULL)',
               (token, queue['name'], message['message'], grant['consumer'], grant['grant_id'], message['cycle'],
                attempt, tick, expires, 'active'))
    db.execute("UPDATE messages SET state='leased' WHERE queue=? AND message=?", (queue['name'], message['message']))
    result = {'status': 'offered', 'message': message['message'], 'receipt': token, 'revision': 1,
              'attempt': attempt, 'cycle': message['cycle'], 'offered_at': tick,
              'expires_at': expires, 'body': json.loads(message['body'])}
    if 'inbox' in args:
        inbox = identifier(args['inbox'], 'inbox')
        path = write_inbox_file(exchange_path(exchange_root(args['exchange']), 'inbox', inbox),
                                json.loads(message['body']))
        result['inbox'] = str(path)
    return result


def extend(db, args):
    attempt = live_attempt(db, args)
    queue = queue_row(db, attempt['queue'])
    tick = clock(db)
    requested = integer(args.get('until'), 'until', tick + 1)
    require(requested > attempt['expires_at'], 'extension_does_not_advance')
    maximum = attempt['offered_at'] + queue['max_visibility']
    require(requested <= maximum, 'extension_limit', latest=maximum)
    revision = attempt['revision'] + 1
    db.execute('UPDATE attempts SET expires_at=?, revision=? WHERE receipt=?', (requested, revision, attempt['receipt']))
    db.execute('INSERT INTO visibility_events VALUES (?,?,?,?,?)',
               (attempt['receipt'], revision, tick, attempt['expires_at'], requested))
    return {'status': 'extended', 'receipt': attempt['receipt'], 'revision': revision, 'expires_at': requested}


def release(db, attempt, reason, effective_tick):
    queue = queue_row(db, attempt['queue'])
    key = (attempt['queue'], attempt['message'])
    if reason == 'rejected' or attempt['number'] >= queue['max_attempts']:
        why = 'consumer_rejected' if reason == 'rejected' else 'attempts_exhausted'
        db.execute('INSERT INTO quarantines VALUES (?,?,?,?,?,?,NULL)',
                   (*key, attempt['cycle'], why, attempt['receipt'], effective_tick))
        db.execute("UPDATE messages SET state='quarantined' WHERE queue=? AND message=?", key)
        return {'message_state': 'quarantined', 'reason': why}
    ready_at = effective_tick + queue['retry_delay']
    db.execute("UPDATE messages SET state='ready', ready_at=? WHERE queue=? AND message=?", (ready_at, *key))
    return {'message_state': 'ready', 'ready_at': ready_at}


def advance(db, args):
    tick = integer(args.get('tick'), 'tick', clock(db))
    expired = rows(db, "SELECT * FROM attempts WHERE state='active' AND expires_at<=? ORDER BY expires_at,receipt", (tick,))
    db.execute('UPDATE virtual_clock SET tick=? WHERE anchor=1', (tick,))
    outcomes = []
    for attempt in expired:
        effective = attempt['expires_at']
        db.execute("UPDATE attempts SET state='expired', closed_at=? WHERE receipt=?", (effective, attempt['receipt']))
        outcomes.append({'receipt': attempt['receipt'], **release(db, attempt, 'expired', effective)})
    return {'status': 'clock_advanced', 'tick': tick, 'expired': outcomes}


def _contract(value):
    require(value in ('autonomous', 'preparatory'), 'invalid_delegation_contract')
    return value


def delegate(db, args):
    """Original queue hands a batch of messages to a branch; only a JSON handoff crosses the boundary."""
    queue = queue_row(db, args.get('queue'))
    require(args.get('operator') == queue['operator'], 'operator_required')
    delegation = identifier(args.get('delegation'), 'delegation')
    branch = identifier(args.get('branch'), 'branch')
    root = exchange_root(args.get('exchange'))
    require(one(db, 'SELECT 1 FROM delegations WHERE delegation=?', (delegation,)) is None, 'delegation_exists')
    entries = args.get('messages')
    require(isinstance(entries, list) and entries, 'invalid_delegation_batch')
    tick = clock(db)
    items = []
    for entry in entries:
        require(isinstance(entry, dict), 'invalid_delegation_batch')
        message = identifier(entry.get('message'), 'message')
        contract = _contract(entry.get('contract'))
        current = one(db, 'SELECT * FROM messages WHERE queue=? AND message=?', (queue['name'], message))
        require(current is not None, 'unknown_message')
        require(independent_lease(db, queue['name'], message) is None, 'message_already_delegated')
        items.append({'message': message, 'contract': contract, 'cycle': current['cycle'],
                      'next_attempt': db.execute(
                          'SELECT count(*)+1 FROM attempts WHERE queue=? AND message=? AND cycle=?',
                          (queue['name'], current['message'], current['cycle'])).fetchone()[0],
                      'body': json.loads(current['body'])})
    db.execute('INSERT INTO delegations VALUES (?,?,?,?,?,?)',
               (delegation, queue['name'], branch, str(root), tick, 'active'))
    for item in items:
        db.execute('INSERT INTO delegation_items VALUES (?,?,?,?,?,?,?)',
                   (delegation, queue['name'], item['message'], item['cycle'], item['contract'],
                    item['next_attempt'], 'leased'))
    handoff = {'delegation': delegation, 'queue': queue['name'], 'branch': branch, 'issued_at': tick,
               'messages': [{'message': item['message'], 'cycle': item['cycle'], 'contract': item['contract'],
                             'next_attempt': item['next_attempt'], 'body': item['body']} for item in items]}
    path = exchange_path(root, 'handoffs', f'{delegation}.json')
    write_json_file(path, handoff)
    return {'status': 'delegated', 'delegation': delegation, 'branch': branch, 'items': len(items),
            'handoff': str(path)}


def import_handoff(db, args):
    """Branch queue imports a delegation handoff from the exchange directory."""
    delegation = identifier(args.get('delegation'), 'delegation')
    root = exchange_root(args.get('exchange'))
    require(one(db, 'SELECT 1 FROM delegations WHERE delegation=?', (delegation,)) is None, 'delegation_exists')
    handoff = read_json_file(exchange_path(root, 'handoffs', f'{delegation}.json'))
    require(isinstance(handoff, dict) and handoff.get('delegation') == delegation, 'invalid_handoff')
    queue = queue_row(db, handoff.get('queue'))
    branch = identifier(handoff.get('branch'), 'branch')
    tick = clock(db)
    db.execute('INSERT INTO delegations VALUES (?,?,?,?,?,?)',
               (delegation, queue['name'], branch, str(root), tick, 'active'))
    entries = handoff.get('messages')
    require(isinstance(entries, list) and entries, 'invalid_handoff')
    for entry in entries:
        message = identifier(entry.get('message'), 'message')
        contract = _contract(entry.get('contract'))
        cycle = integer(entry.get('cycle'), 'cycle', 1)
        next_attempt = integer(entry.get('next_attempt'), 'next_attempt', 1)
        require('body' in entry, 'body_required')
        body = canonical(entry['body'])
        db.execute('INSERT INTO delegation_items VALUES (?,?,?,?,?,?,?)',
                   (delegation, queue['name'], message, cycle, contract, next_attempt, 'leased'))
        db.execute('INSERT OR IGNORE INTO messages VALUES (?,?,?,?,?,?,?,?)',
                   (queue['name'], message, branch, body, handoff['issued_at'], 'delegated', cycle,
                    digest([delegation, queue['name'], message])))
    return {'status': 'handoff_imported', 'delegation': delegation, 'items': len(entries)}


def register_intent(db, args):
    """A pre-dispatch registration on the branch. It is not itself an attempt."""
    delegation = identifier(args.get('delegation'), 'delegation')
    record = one(db, 'SELECT * FROM delegations WHERE delegation=?', (delegation,))
    require(record is not None and record['status'] == 'active', 'delegation_inactive')
    item = one(db, 'SELECT * FROM delegation_items WHERE delegation=? AND message=?',
               (delegation, identifier(args.get('message'), 'message')))
    require(item is not None and item['status'] == 'leased', 'delegation_item_unavailable')
    tick = clock(db)
    db.execute('INSERT OR IGNORE INTO delegation_intents VALUES (?,?,?,?,?)',
               (delegation, item['queue'], item['message'], item['cycle'], tick))
    return {'status': 'intent_registered', 'delegation': delegation, 'message': item['message']}


def _branch_item(db, delegation, message):
    record = one(db, 'SELECT * FROM delegations WHERE delegation=?', (delegation,))
    require(record is not None and record['status'] == 'active', 'delegation_inactive')
    item = one(db, 'SELECT * FROM delegation_items WHERE delegation=? AND message=?', (delegation, message))
    require(item is not None and item['status'] == 'leased', 'delegation_item_unavailable')
    return record, item


def delegated_offer(db, args):
    """Branch actually dispatches a delegated message to its consumer.

    The consumer received-file contains the body alone. A separate dispatch-evidence JSON binds
    the real delivery to the receipt so a crash before any completion record is still recoverable.
    """
    delegation = identifier(args.get('delegation'), 'delegation')
    message = identifier(args.get('message'), 'message')
    record, item = _branch_item(db, delegation, message)
    require(item['contract'] == 'autonomous', 'preparatory_contract_blocks_branch_dispatch')
    grant = check(db, args, 'consumer', item['queue'])
    queue = queue_row(db, item['queue'])
    number = item['next_attempt']
    token = delegated_receipt(item['queue'], message, item['cycle'], number)
    require(one(db, 'SELECT 1 FROM delegation_attempts WHERE receipt=?', (token,)) is None,
            'delegated_attempt_exists')
    tick = clock(db)
    expires = tick + queue['initial_visibility']
    db.execute('INSERT INTO delegation_attempts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,NULL)',
               (token, delegation, item['queue'], message, record['branch'], grant['consumer'],
                grant['grant_id'], item['cycle'], number, tick, expires, 'active'))
    stored = one(db, 'SELECT body FROM messages WHERE queue=? AND message=?', (item['queue'], message))
    body = json.loads(stored['body'])
    inbox = identifier(args.get('inbox'), 'inbox')
    inbox_path = write_inbox_file(exchange_path(record['exchange'], 'inbox', inbox), body)
    evidence = {'receipt': token, 'delegation': delegation, 'queue': item['queue'], 'message': message,
                'cycle': item['cycle'], 'attempt': number, 'body_digest': digest(body),
                'inbox': str(inbox_path), 'offered_at': tick, 'expires_at': expires,
                'branch': record['branch'], 'consumer': grant['consumer']}
    evidence_path = exchange_path(record['exchange'], 'dispatch', f'{token}.json')
    write_json_file(evidence_path, evidence)
    return {'status': 'delegated_offered', 'message': message, 'receipt': token, 'revision': 1,
            'attempt': number, 'cycle': item['cycle'], 'expires_at': expires, 'body': body,
            'inbox': str(inbox_path), 'evidence': str(evidence_path)}
