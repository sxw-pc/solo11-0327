from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from leasequeue.storage import audit, open_db, projection, submit


class Scenario(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.database = Path(directory.name) / 'scenario.sqlite'
        self.serial = 0

    def send(self, action, *, request_id=None, **args):
        self.serial += 1
        raw = {'id': request_id or f'command-{self.serial:03}', 'action': action, 'args': args}
        return submit(self.database, raw)

    def view(self, table):
        with open_db(self.database, readonly=True) as db:
            return projection(db, table)

    def assert_replay(self):
        report = audit(self.database)
        self.assertTrue(report['verified'], report)
        self.assertEqual(report['differences'], [])

