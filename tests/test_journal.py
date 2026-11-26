import json
from pathlib import Path
import subprocess
import sys

from leasequeue.storage import audit, open_db
from .support import Scenario


class JournalTests(Scenario):
    def setUp(self):
        super().setUp()
        raw = json.loads((Path(__file__).resolve().parents[1] / 'fixtures' / 'demo.json').read_text(encoding='utf-8'))
        for item in raw:
            self.send(item['action'], request_id=item['id'], **item['args'])

    def mutate_and_check(self, sql, kind):
        with open_db(self.database) as db:
            db.execute('PRAGMA foreign_keys=OFF')
            db.execute(sql)
        result = subprocess.run([sys.executable, '-B', '-m', 'leasequeue', '--db', str(self.database), 'audit'],
                                cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(kind, {difference['kind'] for difference in json.loads(result.stdout)['differences']})

    def test_missing_projection_detected(self):
        self.mutate_and_check('DELETE FROM messages', 'projection')

    def test_missing_first_input_detected(self):
        self.mutate_and_check('DELETE FROM command_journal WHERE seq=1', 'input_chain')

    def test_missing_tail_input_detected(self):
        self.mutate_and_check('DELETE FROM command_journal WHERE seq=(SELECT max(seq) FROM command_journal)', 'journal_head')

    def test_changed_stored_result_detected(self):
        self.mutate_and_check("UPDATE command_journal SET result='{}' WHERE seq=1", 'command_result')

    def test_audit_and_snapshot_do_not_modify_the_database(self):
        before = self.database.read_bytes()
        self.assertTrue(audit(self.database)['verified'])
        self.assertTrue(self.view('messages'))
        self.assertEqual(self.database.read_bytes(), before)

    def test_exact_retry_preserves_old_result_and_conflict_preserves_journal(self):
        item = json.loads((Path(__file__).resolve().parents[1] / 'fixtures' / 'demo.json').read_text(encoding='utf-8'))[0]
        previous = audit(self.database)['commands']
        first = self.send(item['action'], request_id=item['id'], **item['args'])
        self.assertNotEqual(first['status'], 'request_id_conflict')
        self.assertEqual(self.send('unknown', request_id=item['id'])['status'], 'request_id_conflict')
        self.assertEqual(audit(self.database)['commands'], previous)
        self.assert_replay()

