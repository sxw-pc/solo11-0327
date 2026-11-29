from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import sqlite3

from .schema import SCHEMA, PROJECTIONS


class Rejected(ValueError):
    def __init__(self, reason, **details):
        super().__init__(reason)
        self.result = {'status': reason, **details}


def require(condition, reason, **details):
    if not condition:
        raise Rejected(reason, **details)


def identifier(value, field):
    require(isinstance(value, str) and bool(value.strip()) and len(value) <= 128,
            'invalid_identifier', field=field)
    return value


def integer(value, field, low=0, high=10**12):
    require(type(value) is int and low <= value <= high, 'invalid_number', field=field)
    return value


def canonical(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def exchange_root(value):
    require(isinstance(value, str) and bool(value.strip()), 'invalid_exchange')
    root = Path(value).resolve()
    require(all(part not in ('', '.', '..') for part in Path(value).parts), 'invalid_exchange')
    return root


def exchange_path(root, *parts):
    root_resolved = Path(root).resolve()
    target = root_resolved.joinpath(*parts).resolve()
    require(target == root_resolved or root_resolved in target.parents, 'invalid_exchange_path')
    require(all(part not in ('', '.', '..') for part in parts), 'invalid_exchange_path')
    return target


def write_json_file(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + '.tmp')
    with open(temporary, 'w', encoding='utf-8') as handle:
        handle.write(canonical(payload))
    os.replace(temporary, path)
    return path


def read_json_file(path):
    with open(path, encoding='utf-8') as handle:
        return json.load(handle)


def write_exchange_file(path, record):
    # The durable write that commits an exchange record: atomic (tmp + rename) and
    # idempotent. A crash retry or a second writer with identical content is a no-op;
    # different content under the same name is a conflict, never a silent overwrite.
    path = Path(path)
    if path.exists():
        require(read_json_file(path) == record, 'exchange_file_conflict', path=str(path))
        return path
    return write_json_file(path, record)


@contextmanager
def open_db(database, *, readonly=False):
    address = Path(database).resolve().as_uri() + '?mode=ro' if readonly else database
    with closing(sqlite3.connect(address, uri=readonly, timeout=10, isolation_level=None)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        yield db


def initialize(db):
    db.executescript(SCHEMA)


def one(db, sql, params=()):
    row = db.execute(sql, params).fetchone()
    return dict(row) if row else None


def rows(db, sql, params=()):
    return [dict(row) for row in db.execute(sql, params)]


def clock(db):
    return db.execute('SELECT tick FROM virtual_clock WHERE anchor=1').fetchone()[0]


def projection(db, name):
    if name not in PROJECTIONS:
        raise ValueError(f'Unknown projection: {name}')
    columns = db.execute(f'PRAGMA table_info({name})').fetchall()
    key = ', '.join(row[1] for row in sorted(columns, key=lambda row: row[5]) if row[5])
    return rows(db, f'SELECT * FROM {name} ORDER BY {key}')


def apply(db, raw):
    from .commands import HANDLERS

    request_id = identifier(raw.get('id'), 'id')
    previous = one(db, 'SELECT raw, result FROM command_journal WHERE request_id=?', (request_id,))
    encoded = canonical(raw)
    if previous:
        if previous['raw'] == encoded:
            return json.loads(previous['result'])
        return {'status': 'request_id_conflict'}

    db.execute('SAVEPOINT business_decision')
    try:
        action = raw.get('action')
        handler = HANDLERS.get(action) if isinstance(action, str) else None
        require(handler is not None, 'unknown_action')
        args = raw.get('args', {})
        require(isinstance(args, dict), 'invalid_arguments')
        result = handler(db, args)
    except Rejected as error:
        db.execute('ROLLBACK TO business_decision')
        result = error.result
    finally:
        db.execute('RELEASE business_decision')

    last = one(db, 'SELECT seq, fingerprint FROM command_journal ORDER BY seq DESC LIMIT 1')
    sequence = last['seq'] + 1 if last else 1
    before = last['fingerprint'] if last else None
    fingerprint = digest([sequence, before, raw])
    db.execute('INSERT INTO command_journal VALUES (?,?,?,?,?)',
               (sequence, request_id, encoded, canonical(result), fingerprint))
    db.execute('UPDATE journal_head SET seq=?, fingerprint=? WHERE anchor=1', (sequence, fingerprint))
    return result


def submit(database, raw):
    if not isinstance(raw, dict):
        raise ValueError('A command must be an object')
    canonical(raw)
    with open_db(database) as db:
        initialize(db)
        db.execute('BEGIN IMMEDIATE')
        try:
            result = apply(db, raw)
        except BaseException:
            db.rollback()
            raise
        db.commit()
    return result


def audit(database):
    differences = []
    replayed = 0
    with open_db(database, readonly=True) as live, open_db(':memory:') as rebuilt:
        live.execute('BEGIN')
        initialize(rebuilt)
        archived = rows(live, 'SELECT * FROM command_journal ORDER BY seq')
        before = None
        for expected, row in enumerate(archived, start=1):
            try:
                raw = json.loads(row['raw'])
                fingerprint = digest([expected, before, raw])
                if row['seq'] != expected or raw.get('id') != row['request_id'] or row['fingerprint'] != fingerprint:
                    differences.append({'kind': 'input_chain', 'seq': row['seq']})
                before = fingerprint
                computed = apply(rebuilt, raw)
                replayed += 1
                if canonical(computed) != row['result']:
                    differences.append({'kind': 'command_result', 'seq': row['seq']})
            except (ValueError, AttributeError, TypeError, sqlite3.Error) as error:
                differences.append({'kind': 'invalid_input', 'seq': row['seq'], 'error': str(error)})
        head = one(live, 'SELECT seq, fingerprint FROM journal_head WHERE anchor=1')
        if head != {'seq': len(archived), 'fingerprint': before}:
            differences.append({'kind': 'journal_head'})
        for table in PROJECTIONS:
            if projection(live, table) != projection(rebuilt, table):
                differences.append({'kind': 'projection', 'table': table})
    return {'verified': not differences, 'commands': replayed, 'differences': differences}

