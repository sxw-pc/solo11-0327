import argparse
import json
from pathlib import Path
import sqlite3
import sys

from .schema import PROJECTIONS
from .storage import audit, open_db, projection, submit


def parser():
    root = argparse.ArgumentParser(description=__doc__ or 'Offline middleware decision console')
    root.add_argument('--db', required=True, help='SQLite database file')
    commands = root.add_subparsers(dest='operation', required=True)
    command = commands.add_parser('apply', help='Apply a JSON command from stdin or a UTF-8 file')
    command.add_argument('file', nargs='?', default='-')
    demo = commands.add_parser('demo', help='Run the included scenario into the database')
    demo.add_argument('--fixture', type=Path)
    view = commands.add_parser('snapshot', help='Read a business projection without writing')
    view.add_argument('table', choices=PROJECTIONS)
    commands.add_parser('audit', help='Rebuild from raw inputs and compare all outputs')
    return root


def main():
    options = parser().parse_args()
    exit_code = 0
    try:
        if options.operation == 'apply':
            raw = sys.stdin.read() if options.file == '-' else Path(options.file).read_text(encoding='utf-8')
            output = submit(options.db, json.loads(raw))
        elif options.operation == 'demo':
            fixture = options.fixture or Path(__file__).resolve().parents[1] / 'fixtures' / 'demo.json'
            scenario = json.loads(fixture.read_text(encoding='utf-8'))
            output = [{'id': raw['id'], **submit(options.db, raw)} for raw in scenario]
        elif options.operation == 'snapshot':
            with open_db(options.db, readonly=True) as db:
                output = projection(db, options.table)
        else:
            output = audit(options.db)
            exit_code = int(not output['verified'])
    except (OSError, sqlite3.Error, ValueError) as error:
        print(json.dumps({'error': str(error)}), file=sys.stderr)
        return 2
    print(json.dumps(output, ensure_ascii=True, sort_keys=True, indent=2))
    return exit_code


if __name__ == '__main__':
    raise SystemExit(main())

