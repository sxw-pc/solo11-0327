import json

from .authority import check
from .delivery import live_attempt, receipt_row, release
from .intake import operator_queue
from .storage import clock, identifier, one, require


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

