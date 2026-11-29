from .storage import canonical, clock, identifier, integer, one, require


def queue_row(db, name):
    name = identifier(name, 'queue')
    queue = one(db, 'SELECT * FROM queues WHERE name=?', (name,))
    require(queue is not None, 'unknown_queue')
    return queue


def operator_queue(db, args):
    queue = queue_row(db, args.get('queue'))
    require(queue['operator'] == args.get('operator'), 'operator_required')
    return queue


def create(db, args):
    name = identifier(args.get('queue'), 'queue')
    operator = identifier(args.get('operator'), 'operator')
    initial = integer(args.get('visibility'), 'visibility', 1)
    maximum = integer(args.get('maximum'), 'maximum', initial)
    attempts = integer(args.get('attempts'), 'attempts', 1, 128)
    delay = integer(args.get('retry_delay', 0), 'retry_delay')
    credit = integer(args.get('renewal_credit', 0), 'renewal_credit')
    require(one(db, 'SELECT 1 FROM queues WHERE name=?', (name,)) is None, 'queue_exists')
    db.execute('INSERT INTO queues VALUES (?,?,?,?,?,?,0,?)', (name, operator, initial, maximum, attempts, delay, credit))
    return {'status': 'queue_created', 'queue': name}


def publisher(db, args):
    queue = operator_queue(db, args)
    name = identifier(args.get('publisher'), 'publisher')
    enabled = args.get('enabled', True)
    require(type(enabled) is bool, 'invalid_publisher_switch')
    db.execute('INSERT INTO publisher_bindings VALUES (?,?,?) ON CONFLICT(queue,publisher) '
               'DO UPDATE SET enabled=excluded.enabled', (queue['name'], name, enabled))
    return {'status': 'publisher_enabled' if enabled else 'publisher_disabled', 'publisher': name}


def pause(db, args):
    queue = operator_queue(db, args)
    enabled = args.get('paused')
    require(type(enabled) is bool, 'invalid_pause_switch')
    db.execute('UPDATE queues SET paused=? WHERE name=?', (enabled, queue['name']))
    return {'status': 'queue_paused' if enabled else 'queue_resumed'}


def publish(db, args):
    queue = queue_row(db, args.get('queue'))
    actor = identifier(args.get('publisher'), 'publisher')
    key = identifier(args.get('message'), 'message')
    binding = one(db, 'SELECT enabled FROM publisher_bindings WHERE queue=? AND publisher=?', (queue['name'], actor))
    require(binding and binding['enabled'], 'publisher_not_bound')
    require('body' in args, 'body_required')
    body = canonical(args['body'])
    require(len(body) <= 65536, 'body_too_large')
    previous = one(db, 'SELECT * FROM messages WHERE queue=? AND message=?', (queue['name'], key))
    if previous:
        require((previous['body'], previous['publisher']) == (body, actor), 'message_conflict')
        return {'status': 'publish_duplicate', 'message': key, 'cycle': previous['cycle']}
    order = db.execute('SELECT coalesce(max(enqueued),0)+1 FROM messages').fetchone()[0]
    db.execute('INSERT INTO messages VALUES (?,?,?,?,?,?,1,?)', (queue['name'], key, actor, body, clock(db), 'ready', order))
    return {'status': 'published', 'message': key}

