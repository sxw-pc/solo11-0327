import json

from .authority import check
from .delivery import live_attempt, receipt_row, release, settle_shared_renewal
from .intake import operator_queue, queue_row
from .storage import clock, exchange_path, exchange_root, identifier, one, read_json_file, require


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
    root = exchange_root(args['exchange']) if args.get('exchange') is not None else None
    if choice == 'complete':
        db.execute("UPDATE messages SET state='completed' WHERE queue=? AND message=?", (attempt['queue'], attempt['message']))
        result = {'status': state, 'message_state': 'completed', 'receipt': attempt['receipt']}
    else:
        result = {'status': state, 'receipt': attempt['receipt'], **release(db, attempt, state, tick)}
    settlement = settle_shared_renewal(db, attempt, choice, tick, root)
    if settlement is not None:
        result['settlement'] = settlement
    return result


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


def import_settlement(db, args):
    """Recover the final state of a lease from the other desk's settlement file.

    The real expiration tick travels with the attempt itself, so a timeout settlement
    requeues from the true deadline, and an old revision can never settle a lease that
    has already been renewed. Importing twice changes nothing.
    """
    root = exchange_root(args.get('exchange'))
    token = identifier(args.get('receipt'), 'receipt')
    path = exchange_path(root, 'settlements', f'{token}.json')
    require(path.exists(), 'settlement_file_missing', receipt=token)
    record = read_json_file(path)
    require(isinstance(record, dict) and record.get('type') == 'settlement'
            and record.get('receipt') == token, 'invalid_settlement_file')
    queue = queue_row(db, record.get('queue'))
    disposition = record.get('disposition')
    require(disposition in ('complete', 'retry', 'reject', 'expired'), 'invalid_disposition')
    prior = one(db, 'SELECT * FROM lease_settlements WHERE receipt=?', (token,))
    if prior is not None:
        require(prior['disposition'] == disposition, 'settlement_conflict')
        return {'status': 'settlement_duplicate', 'receipt': token, 'disposition': disposition}
    attempt = one(db, 'SELECT * FROM attempts WHERE receipt=?', (token,))
    require(attempt is not None, 'unknown_receipt')
    require(attempt['queue'] == queue['name'] and attempt['message'] == record.get('message')
            and attempt['cycle'] == record.get('cycle') and attempt['number'] == record.get('attempt'),
            'settlement_mismatch')
    require(attempt['state'] == 'active', 'receipt_not_current', receipt_state=attempt['state'])
    require(record.get('revision') == attempt['revision'], 'stale_revision',
            current_revision=attempt['revision'])
    tick = clock(db)
    effective = attempt['expires_at'] if disposition == 'expired' else tick
    state = {'complete': 'completed', 'retry': 'released', 'reject': 'rejected',
             'expired': 'expired'}[disposition]
    db.execute('UPDATE attempts SET state=?, closed_at=? WHERE receipt=?', (state, effective, token))
    renewal = one(db, "SELECT * FROM shared_renewals WHERE receipt=? AND state='active'", (token,))
    if renewal is not None:
        db.execute("UPDATE shared_renewals SET state='returned', returned_at=? WHERE renewal=?",
                   (tick, renewal['renewal']))
    db.execute('INSERT INTO lease_settlements VALUES (?,?,?,?,?,?,?,?)',
               (token, queue['name'], attempt['message'], record.get('renewal'), disposition,
                attempt['revision'], effective, tick))
    if disposition == 'complete':
        db.execute("UPDATE messages SET state='completed' WHERE queue=? AND message=?",
                   (queue['name'], attempt['message']))
        return {'status': 'settlement_imported', 'disposition': disposition,
                'message_state': 'completed', 'receipt': token}
    reason = {'retry': 'released', 'reject': 'rejected', 'expired': 'expired'}[disposition]
    return {'status': 'settlement_imported', 'disposition': disposition, 'receipt': token,
            **release(db, attempt, reason, effective)}

