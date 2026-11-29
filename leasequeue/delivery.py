import json

from .authority import check
from .intake import queue_row
from .storage import (clock, digest, exchange_path, exchange_root, identifier, integer, one,
                      read_json_file, require, rows, write_exchange_file)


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


def offer(db, args):
    queue = queue_row(db, args.get('queue'))
    grant = check(db, args, 'consumer', queue['name'])
    require(not queue['paused'], 'offers_paused')
    tick = clock(db)
    message = one(db, 'SELECT * FROM messages WHERE queue=? AND state=? AND ready_at<=? '
                      'ORDER BY ready_at,enqueued LIMIT 1', (queue['name'], 'ready', tick))
    if message is None:
        future = one(db, "SELECT min(ready_at) AS tick FROM messages WHERE queue=? AND state='ready'", (queue['name'],))
        return {'status': 'nothing_visible', 'next_ready_at': future['tick']}
    attempt = db.execute('SELECT count(*)+1 FROM attempts WHERE queue=? AND message=? AND cycle=?',
                         (queue['name'], message['message'], message['cycle'])).fetchone()[0]
    token = digest([queue['name'], message['message'], message['cycle'], attempt])[:32]
    expires = tick + queue['initial_visibility']
    db.execute('INSERT INTO attempts VALUES (?,?,?,?,?,?,?,?,?,1,?,NULL)',
               (token, queue['name'], message['message'], grant['consumer'], grant['grant_id'], message['cycle'],
                attempt, tick, expires, 'active'))
    db.execute("UPDATE messages SET state='leased' WHERE queue=? AND message=?", (queue['name'], message['message']))
    return {'status': 'offered', 'message': message['message'], 'receipt': token, 'revision': 1,
            'attempt': attempt, 'cycle': message['cycle'], 'expires_at': expires, 'body': json.loads(message['body'])}


def renewal_number(receipt, revision):
    """The public number of a shared renewal: unique per receipt and new revision."""
    return f'{receipt}-{revision}'


def renewal_record(queue, attempt, revision, until):
    # Only deterministic fields travel in the file, so a crash retry rewrites it identically.
    return {'type': 'renewal', 'renewal': renewal_number(attempt['receipt'], revision),
            'queue': queue, 'message': attempt['message'], 'receipt': attempt['receipt'],
            'cycle': attempt['cycle'], 'attempt': attempt['number'], 'revision': revision,
            'old_deadline': attempt['expires_at'], 'new_deadline': until,
            'extra': until - attempt['expires_at']}


def extend(db, args):
    attempt = live_attempt(db, args)
    queue = queue_row(db, attempt['queue'])
    tick = clock(db)
    requested = integer(args.get('until'), 'until', tick + 1)
    require(requested > attempt['expires_at'], 'extension_does_not_advance')
    maximum = attempt['offered_at'] + queue['max_visibility']
    require(requested <= maximum, 'extension_limit', latest=maximum)
    revision = attempt['revision'] + 1
    if args.get('exchange') is None:
        db.execute('UPDATE attempts SET expires_at=?, revision=? WHERE receipt=?', (requested, revision, attempt['receipt']))
        db.execute('INSERT INTO visibility_events VALUES (?,?,?,?,?)',
                   (attempt['receipt'], revision, tick, attempt['expires_at'], requested))
        return {'status': 'extended', 'receipt': attempt['receipt'], 'revision': revision, 'expires_at': requested}
    # Shared renewal between two desks holding the same lease: together they may occupy at
    # most renewal_credit extra ticks. The durable JSON file in the exchange directory is
    # the one persistent operation that exclusively occupies the budget — it is written
    # before the local commit, so even a crash without a receipt leaves the budget spent.
    # Callers cannot mark a file as a mere prepare; every written renewal file counts.
    root = exchange_root(args.get('exchange'))
    record = renewal_record(queue['name'], attempt, revision, requested)
    occupied = db.execute("SELECT coalesce(sum(extra),0) FROM shared_renewals "
                          "WHERE queue=? AND state='active'", (queue['name'],)).fetchone()[0]
    require(occupied + record['extra'] <= queue['renewal_credit'], 'renewal_budget_exceeded',
            occupied=occupied, extra=record['extra'], credit=queue['renewal_credit'])
    path = write_exchange_file(exchange_path(root, 'renewals', f"{record['renewal']}.json"), record)
    db.execute('INSERT INTO shared_renewals VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)',
               (record['renewal'], queue['name'], attempt['message'], attempt['receipt'],
                attempt['cycle'], attempt['number'], revision, attempt['expires_at'], requested,
                record['extra'], 'local', tick, 'active'))
    db.execute('UPDATE attempts SET expires_at=?, revision=? WHERE receipt=?', (requested, revision, attempt['receipt']))
    db.execute('INSERT INTO visibility_events VALUES (?,?,?,?,?)',
               (attempt['receipt'], revision, tick, attempt['expires_at'], requested))
    return {'status': 'extended', 'receipt': attempt['receipt'], 'revision': revision,
            'expires_at': requested, 'renewal': record['renewal'], 'exchange': str(path)}


def import_renewal(db, args):
    """Record a renewal file written by the other desk (or orphaned by a crash of this one).

    Imports are factual: the file already occupies the shared budget, so recording it is
    never refused, and recording it twice deducts nothing more.
    """
    root = exchange_root(args.get('exchange'))
    token = identifier(args.get('receipt'), 'receipt')
    revision = integer(args.get('revision'), 'revision', 1)
    number = renewal_number(token, revision)
    path = exchange_path(root, 'renewals', f'{number}.json')
    require(path.exists(), 'renewal_file_missing', renewal=number)
    record = read_json_file(path)
    require(isinstance(record, dict) and record.get('type') == 'renewal'
            and record.get('renewal') == number and record.get('receipt') == token
            and record.get('revision') == revision, 'invalid_renewal_file')
    queue = queue_row(db, record.get('queue'))
    prior = one(db, 'SELECT * FROM shared_renewals WHERE renewal=?', (number,))
    if prior is not None:
        return {'status': 'renewal_duplicate', 'renewal': number, 'renewal_state': prior['state']}
    attempt = one(db, 'SELECT * FROM attempts WHERE receipt=?', (token,))
    require(attempt is not None, 'unknown_receipt')
    require(attempt['queue'] == queue['name'] and attempt['message'] == record.get('message')
            and attempt['cycle'] == record.get('cycle') and attempt['number'] == record.get('attempt'),
            'renewal_mismatch')
    require(attempt['state'] == 'active', 'receipt_not_current', receipt_state=attempt['state'])
    require(record.get('old_deadline') == attempt['expires_at'] and revision == attempt['revision'] + 1,
            'renewal_conflict', current_revision=attempt['revision'], current_deadline=attempt['expires_at'])
    until = integer(record.get('new_deadline'), 'new_deadline', 1)
    extra = integer(record.get('extra'), 'extra', 1)
    require(until == attempt['expires_at'] + extra, 'renewal_mismatch')
    maximum = attempt['offered_at'] + queue['max_visibility']
    require(until <= maximum, 'extension_limit', latest=maximum)
    tick = clock(db)
    db.execute('INSERT INTO shared_renewals VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)',
               (number, queue['name'], attempt['message'], token, attempt['cycle'],
                attempt['number'], revision, attempt['expires_at'], until, extra, 'remote',
                tick, 'active'))
    db.execute('UPDATE attempts SET expires_at=?, revision=? WHERE receipt=?', (until, revision, token))
    db.execute('INSERT INTO visibility_events VALUES (?,?,?,?,?)',
               (token, revision, tick, attempt['expires_at'], until))
    return {'status': 'renewal_imported', 'renewal': number, 'receipt': token,
            'revision': revision, 'expires_at': until}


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


def settle_shared_renewal(db, attempt, disposition, effective, root):
    """Finalizing an attempt returns its shared renewal budget locally and, when an
    exchange is configured, publishes the deterministic final-state record for the
    other desk. Returns the settlement file path, or None when nothing was shared."""
    renewal = one(db, "SELECT * FROM shared_renewals WHERE receipt=? AND state='active'",
                    (attempt['receipt'],))
    if renewal is None:
        return None
    tick = clock(db)
    db.execute("UPDATE shared_renewals SET state='returned', returned_at=? WHERE renewal=?",
               (tick, renewal['renewal']))
    db.execute('INSERT INTO lease_settlements VALUES (?,?,?,?,?,?,?,?)',
               (attempt['receipt'], attempt['queue'], attempt['message'], renewal['renewal'],
                disposition, attempt['revision'], effective, tick))
    if root is None:
        return None
    record = {'type': 'settlement', 'queue': attempt['queue'], 'message': attempt['message'],
              'receipt': attempt['receipt'], 'cycle': attempt['cycle'], 'attempt': attempt['number'],
              'revision': attempt['revision'], 'renewal': renewal['renewal'],
              'disposition': disposition}
    path = write_exchange_file(exchange_path(root, 'settlements', f"{attempt['receipt']}.json"), record)
    return str(path)


def advance(db, args):
    tick = integer(args.get('tick'), 'tick', clock(db))
    expired = rows(db, "SELECT * FROM attempts WHERE state='active' AND expires_at<=? ORDER BY expires_at,receipt", (tick,))
    db.execute('UPDATE virtual_clock SET tick=? WHERE anchor=1', (tick,))
    root = exchange_root(args['exchange']) if args.get('exchange') is not None else None
    outcomes = []
    for attempt in expired:
        effective = attempt['expires_at']
        db.execute("UPDATE attempts SET state='expired', closed_at=? WHERE receipt=?", (effective, attempt['receipt']))
        outcome = {'receipt': attempt['receipt'], **release(db, attempt, 'expired', effective)}
        settlement = settle_shared_renewal(db, attempt, 'expired', effective, root)
        if settlement is not None:
            outcome['settlement'] = settlement
        outcomes.append(outcome)
    return {'status': 'clock_advanced', 'tick': tick, 'expired': outcomes}

