from .intake import operator_queue
from .storage import clock, identifier, integer, one, require


GRANT_TABLES = {'consumer': 'consumer_grants', 'inspection': 'inspection_grants'}


def issue(db, args, kind):
    queue = operator_queue(db, args)
    grant = identifier(args.get('grant'), 'grant')
    actor = identifier(args.get('actor'), 'actor')
    end = integer(args.get('expires'), 'expires', clock(db) + 1)
    flag_name = 'can_dispose' if kind == 'consumer' else 'include_payload'
    flag = args.get(flag_name, False)
    require(type(flag) is bool, 'invalid_grant_scope')
    require(one(db, 'SELECT 1 FROM consumer_grants WHERE grant_id=? UNION ALL '
                    'SELECT 1 FROM inspection_grants WHERE grant_id=?', (grant, grant)) is None,
            'grant_exists')
    db.execute(f'INSERT INTO {GRANT_TABLES[kind]} VALUES (?,?,?,?,?,0)', (grant, queue['name'], actor, flag, end))
    return {'status': f'{kind}_grant_issued', 'grant': grant}


def revoke(db, args):
    queue = operator_queue(db, args)
    kind = args.get('kind')
    require(isinstance(kind, str) and kind in GRANT_TABLES, 'invalid_grant_kind')
    grant = identifier(args.get('grant'), 'grant')
    table = GRANT_TABLES[kind]
    result = db.execute(f'UPDATE {table} SET revoked=1 WHERE grant_id=? AND queue=?', (grant, queue['name']))
    require(result.rowcount == 1, 'unknown_grant')
    return {'status': 'grant_revoked', 'grant': grant}


def check(db, args, kind, queue):
    table = GRANT_TABLES[kind]
    actor_column = 'consumer' if kind == 'consumer' else 'inspector'
    key = identifier(args.get('grant'), 'grant')
    grant = one(db, f'SELECT * FROM {table} WHERE grant_id=?', (key,))
    require(grant is not None and grant['queue'] == queue and grant[actor_column] == args.get('actor'),
            f'{kind}_grant_required')
    require(not grant['revoked'] and clock(db) < grant['expires'], 'grant_inactive')
    return grant

