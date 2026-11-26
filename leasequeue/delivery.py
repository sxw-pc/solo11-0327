import json

from .authority import check
from .intake import queue_row
from .storage import clock, digest, identifier, integer, one, require, rows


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

