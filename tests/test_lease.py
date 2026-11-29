import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from leasequeue.storage import audit, canonical, open_db, submit, write_json_file

from .support import Scenario


class TwoQueueScenario(unittest.TestCase):
    """Two independent SQLite queue databases exchanging JSON through a scratch directory."""

    queue_args = dict(visibility=4, maximum=12, attempts=2, retry_delay=2)

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.exchange = root / 'exchange'
        self.origin_db = root / 'origin.sqlite'
        self.branch_db = root / 'branch.sqlite'
        self.serial = 0
        self.origin_operator = {'queue': 'mail', 'operator': 'owner'}
        self.branch_operator = {'queue': 'mail', 'operator': 'branch-owner'}
        self.origin_worker = {'actor': 'alex', 'grant': 'origin-grant'}
        self.branch_worker = {'actor': 'bea', 'grant': 'branch-grant'}

    def send(self, database, action, *, request_id=None, **args):
        self.serial += 1
        raw = {'id': request_id or f'command-{self.serial:03}', 'action': action, 'args': args}
        return submit(database, raw)

    def origin(self, action, **args):
        return self.send(self.origin_db, action, **args)

    def branch(self, action, **args):
        return self.send(self.branch_db, action, **args)

    def view(self, database, table):
        with open_db(database, readonly=True) as db:
            rows = [dict(row) for row in db.execute(f'SELECT * FROM {table}')]
        return rows

    def inbox(self, name):
        return (self.exchange / 'inbox' / name).read_bytes()

    def assert_replay(self, *databases):
        for database in databases:
            report = audit(database)
            self.assertTrue(report['verified'], report)
            self.assertEqual(report['differences'], [])

    def create_queues(self):
        self.assertEqual(self.origin('create_queue', **self.origin_operator, **self.queue_args)['status'],
                         'queue_created')
        self.assertEqual(self.branch('create_queue', **self.branch_operator, **self.queue_args)['status'],
                         'queue_created')
        self.origin('bind_publisher', **self.origin_operator, publisher='sender')
        self.origin('grant_consumer', **self.origin_operator, **self.origin_worker,
                    can_dispose=True, expires=100)
        self.branch('grant_consumer', **self.branch_operator, **self.branch_worker,
                    can_dispose=True, expires=100)

    def publish_pair(self):
        first = self.origin('publish', queue='mail', publisher='sender', message='m1',
                            body={'content': 'first'})
        second = self.origin('publish', queue='mail', publisher='sender', message='m2',
                             body={'content': 'second'})
        self.assertEqual((first['status'], second['status']), ('published', 'published'))

    def delegate_pair(self, first_contract, second_contract, delegation='delegation-1'):
        result = self.origin(
            'delegate', **self.origin_operator, delegation=delegation, branch='branch',
            exchange=str(self.exchange),
            messages=[{'message': 'm1', 'contract': first_contract},
                      {'message': 'm2', 'contract': second_contract}])
        self.assertEqual(result['status'], 'delegated')
        imported = self.branch('import_handoff', delegation=delegation, exchange=str(self.exchange))
        self.assertEqual(imported['status'], 'handoff_imported')
        return result

    def branch_offer(self, delegation, message, inbox):
        return self.branch('delegated_offer', delegation=delegation, message=message,
                           **self.branch_worker, inbox=inbox)

    def origin_offer(self, inbox=None):
        args = dict(queue='mail', **self.origin_worker)
        if inbox is not None:
            args.update(exchange=str(self.exchange), inbox=inbox)
        return self.origin('offer', **args)


class DelegationContractTests(TwoQueueScenario):
    def test_autonomous_first_item_dispatched_by_branch_while_origin_keeps_working(self):
        self.create_queues()
        self.publish_pair()
        # The first item may be delivered independently by the branch; the second remains the
        # origin's own work under a preparatory contract.
        self.delegate_pair('autonomous', 'preparatory')

        branch_offer = self.branch_offer('delegation-1', 'm1', 'm1.consumer')
        self.assertEqual(branch_offer['status'], 'delegated_offered')
        self.assertEqual((branch_offer['message'], branch_offer['attempt'], branch_offer['cycle']),
                         ('m1', 1, 1))
        # The consumer received-file holds the body and nothing else.
        self.assertEqual(self.inbox('m1.consumer'), canonical({'content': 'first'}).encode())
        self.assertEqual(json.loads(self.inbox('m1.consumer')), {'content': 'first'})

        # After writing the handoff the original queue still serves other work and must not
        # double-dispatch the autonomously leased item.
        origin_offer = self.origin_offer('m2.consumer')
        self.assertEqual(origin_offer['message'], 'm2')
        self.assertEqual(origin_offer['attempt'], 1)
        self.assertEqual(self.inbox('m2.consumer'), canonical({'content': 'second'}).encode())
        nothing = self.origin('offer', queue='mail', **self.origin_worker)
        self.assertEqual(nothing['status'], 'nothing_visible')

        origin_attempts = self.view(self.origin_db, 'attempts')
        self.assertEqual([(row['message'], row['number']) for row in origin_attempts], [('m2', 1)])
        self.assert_replay(self.origin_db, self.branch_db)

    def test_preparatory_contract_keeps_first_dispatch_with_origin_and_blocks_stale_branch_material(self):
        self.create_queues()
        self.publish_pair()
        self.delegate_pair('preparatory', 'preparatory')

        # A pre-dispatch registration is bookkeeping only: it never counts as an attempt.
        for message in ('m1', 'm2'):
            self.assertEqual(self.branch('register_intent', delegation='delegation-1',
                                         message=message)['status'], 'intent_registered')
        self.assertEqual(self.view(self.branch_db, 'delegation_attempts'), [])
        self.assertEqual(self.view(self.origin_db, 'attempts'), [])

        # The branch cannot deliver a preparatory item, even when holding the old handoff material.
        blocked = self.branch_offer('delegation-1', 'm1', 'stale.consumer')
        self.assertEqual(blocked['status'], 'preparatory_contract_blocks_branch_dispatch')
        self.assertFalse((self.exchange / 'inbox' / 'stale.consumer').exists())

        # The original queue really performs the first dispatch of the first item this cycle.
        first = self.origin_offer('m1.consumer')
        self.assertEqual((first['message'], first['attempt']), ('m1', 1))
        self.assertEqual(self.inbox('m1.consumer'), canonical({'content': 'first'}).encode())
        second = self.origin_offer('m2.consumer')
        self.assertEqual((second['message'], second['attempt']), ('m2', 1))

        # Repeated branch attempts with the stale material still cannot emit a duplicate in-cycle.
        self.assertEqual(self.branch_offer('delegation-1', 'm1', 'duplicate.consumer')['status'],
                         'preparatory_contract_blocks_branch_dispatch')
        self.assertFalse((self.exchange / 'inbox' / 'duplicate.consumer').exists())
        self.assertEqual(
            [(row['message'], row['number']) for row in self.view(self.origin_db, 'attempts')],
            [('m1', 1), ('m2', 1)])
        self.assertEqual(self.view(self.branch_db, 'delegation_attempts'), [])
        self.assert_replay(self.origin_db, self.branch_db)

    def test_mixed_contracts_route_each_item_to_its_allowed_sender(self):
        self.create_queues()
        self.publish_pair()
        self.delegate_pair('autonomous', 'preparatory')

        branch_offer = self.branch_offer('delegation-1', 'm1', 'm1.consumer')
        self.assertEqual(branch_offer['status'], 'delegated_offered')
        self.assertEqual(self.branch_offer('delegation-1', 'm2', 'm2.consumer')['status'],
                         'preparatory_contract_blocks_branch_dispatch')

        origin_offer = self.origin_offer('m2.consumer')
        self.assertEqual((origin_offer['message'], origin_offer['attempt']), ('m2', 1))
        self.assertEqual(self.origin_offer()['status'], 'nothing_visible')
        self.assertEqual(self.inbox('m1.consumer'), canonical({'content': 'first'}).encode())
        self.assertEqual(self.inbox('m2.consumer'), canonical({'content': 'second'}).encode())
        self.assert_replay(self.origin_db, self.branch_db)


class ReturnedDelegationTests(TwoQueueScenario):
    """Exercise 2: an in-force delegation whose first item is done and whose second is pending."""

    def setUp(self):
        super().setUp()
        self.create_queues()
        self.publish_pair()
        self.delegate_pair('autonomous', 'autonomous')
        # First item was really dispatched by the branch and its completion receipt is already filed.
        first = self.branch_offer('delegation-1', 'm1', 'm1.consumer')
        self.first_receipt = first['receipt']
        self.assertEqual(self.origin('import_dispatch_evidence', delegation='delegation-1',
                                     message='m1', receipt=self.first_receipt)['status'],
                         'dispatch_imported')
        self.assertEqual(
            self.branch('delegated_dispose', delegation='delegation-1', receipt=self.first_receipt,
                        revision=1, **self.branch_worker, disposition='complete')['status'],
            'completed')
        self.assertEqual(self.origin('import_receipt', delegation='delegation-1', message='m1',
                                     receipt=self.first_receipt)['status'], 'completed')

    def _returned_manifest(self):
        result = self.branch('return_delegation', delegation='delegation-1')
        self.assertEqual(result['status'], 'delegation_returned')
        return result

    def test_branch_dispatch_before_crash_is_acknowledged_from_evidence(self):
        # The branch really performed the first pickup of m2; the process exits before any
        # completion record is written on either side.
        offer = self.branch_offer('delegation-1', 'm2', 'm2.consumer')
        second_receipt = offer['receipt']
        self.assertEqual((offer['attempt'], offer['cycle']), (1, 1))
        self.assertEqual(self.inbox('m2.consumer'), canonical({'content': 'second'}).encode())
        evidence_path = self.exchange / 'dispatch' / f'{second_receipt}.json'
        self.assertTrue(evidence_path.exists())
        evidence = json.loads(evidence_path.read_text())
        self.assertEqual(evidence['receipt'], second_receipt)
        self.assertEqual(evidence['inbox'], str(self.exchange / 'inbox' / 'm2.consumer'))
        self.assertEqual(evidence['attempt'], 1)
        self.assertEqual(evidence['expires_at'], 4)
        self.assertNotIn('queue_name', json.loads(self.inbox('m2.consumer')))

        # The branch hands back authority while claiming (wrongly, relative to the evidence) that
        # nothing was dispatched. Its consumer grant is revoked as part of the return.
        self._returned_manifest()
        late = self.branch('delegated_dispose', delegation='delegation-1', receipt=second_receipt,
                           revision=1, **self.branch_worker, disposition='complete')
        self.assertIn(late['status'], ('delegation_inactive', 'grant_inactive'))

        # Recovery: evidence import plus return reconciliation must still count the real dispatch once.
        self.assertEqual(self.origin('import_dispatch_evidence', delegation='delegation-1',
                                     message='m2', receipt=second_receipt)['status'],
                         'dispatch_imported')
        self.assertEqual(self.origin('import_return', delegation='delegation-1',
                                     message='m1')['status'], 'return_already_recorded')
        self.assertEqual(self.origin('import_return', delegation='delegation-1',
                                     message='m2')['status'], 'delegated_dispatch_acknowledged')
        attempts = [row for row in self.view(self.origin_db, 'attempts') if row['message'] == 'm2']
        self.assertEqual([(row['number'], row['state']) for row in attempts], [(1, 'active')])
        self.assert_replay(self.origin_db, self.branch_db)

    def test_independent_probe_at_same_path_does_not_consume_the_delegated_quota(self):
        # A separate, independent normal queue delivers a probe with the same body into the same
        # consumer path. The delegated m2 itself was never dispatched.
        probe_db = self.origin_db.parent / 'probe.sqlite'
        probe_serial = 0
        def probe(action, **args):
            nonlocal probe_serial
            probe_serial += 1
            return submit(probe_db, {'id': f'probe-{probe_serial:03}', 'action': action, 'args': args})
        probe('create_queue', queue='mail', operator='probe-owner', **self.queue_args)
        probe('bind_publisher', queue='mail', operator='probe-owner', publisher='probe-sender')
        probe('publish', queue='mail', publisher='probe-sender', message='probe-1',
              body={'content': 'second'})
        probe('grant_consumer', queue='mail', operator='probe-owner', actor='pat',
              grant='probe-grant', can_dispose=True, expires=100)
        probe_offer = probe('offer', queue='mail', actor='pat', grant='probe-grant',
                            exchange=str(self.exchange), inbox='m2.consumer')
        self.assertEqual(probe_offer['status'], 'offered')
        self.assertEqual(self.inbox('m2.consumer'), canonical({'content': 'second'}).encode())

        # No dispatch evidence exists for the delegated item: the probe body alone cannot bind it.
        dispatch_files = list((self.exchange / 'dispatch').glob('*.json'))
        self.assertEqual({json.loads(path.read_text())['message'] for path in dispatch_files}, {'m1'})

        self._returned_manifest()
        self.assertEqual(self.origin('import_return', delegation='delegation-1',
                                     message='m2')['status'], 'delegation_reclaimed')

        # The original queue really takes m2 back and performs its first dispatch itself.
        message = next(row for row in self.view(self.origin_db, 'messages') if row['message'] == 'm2')
        self.assertEqual(message['state'], 'ready')
        own_offer = self.origin_offer()
        self.assertEqual((own_offer['message'], own_offer['attempt']), ('m2', 1))
        self.assertEqual(own_offer['expires_at'], 4)
        attempts = [row for row in self.view(self.origin_db, 'attempts') if row['message'] == 'm2']
        self.assertEqual(len(attempts), 1)
        self.assert_replay(self.origin_db, self.branch_db, probe_db)

    def test_two_exercises_share_observable_todos_bytes_and_counts(self):
        # Snapshot the probe exercise, then rebuild the branch-dispatched exercise and confirm the
        # two databases expose the same outstanding work, the same consumer bytes and totals.
        probe_db = self.origin_db.parent / 'probe.sqlite'
        probe_serial = 0
        def probe(action, **args):
            nonlocal probe_serial
            probe_serial += 1
            return submit(probe_db, {'id': f'probe-{probe_serial:03}', 'action': action, 'args': args})
        probe('create_queue', queue='mail', operator='probe-owner', **self.queue_args)
        probe('bind_publisher', queue='mail', operator='probe-owner', publisher='probe-sender')
        probe('publish', queue='mail', publisher='probe-sender', message='probe-1',
              body={'content': 'second'})
        probe('grant_consumer', queue='mail', operator='probe-owner', actor='pat',
              grant='probe-grant', can_dispose=True, expires=100)
        probe('offer', queue='mail', actor='pat', grant='probe-grant',
              exchange=str(self.exchange), inbox='m2.consumer')
        self._returned_manifest()
        self.origin('import_return', delegation='delegation-1', message='m2')
        probe_bytes = self.inbox('m2.consumer')
        probe_todos = self._outstanding(self.origin_db)
        probe_total = self._total_attempts(self.origin_db)

        # Rebuild the "really dispatched before crash" exercise in a fresh scratch directory.
        with TemporaryDirectory() as other:
            other_root = Path(other)
            self._build_dispatched_exercise(other_root)
            self.assertEqual((other_root / 'exchange' / 'inbox' / 'm2.consumer').read_bytes(),
                             probe_bytes)
            # Both exercises leave m2 outstanding for the same queue with the same readiness tick;
            # only the evidence-backed branch dispatch counts (one attempt) versus the probe (none).
            self.assertEqual(self._outstanding(other_root / 'origin.sqlite'), probe_todos)
            self.assertEqual(self._total_attempts(other_root / 'origin.sqlite') - 1, probe_total)
        self.assert_replay(self.origin_db, self.branch_db, probe_db)

    def _build_dispatched_exercise(self, root):
        exchange = root / 'exchange'
        origin_db = root / 'origin.sqlite'
        branch_db = root / 'branch.sqlite'
        serial = 0
        def send(database, action, **args):
            nonlocal serial
            serial += 1
            return submit(database, {'id': f'command-{serial:03}', 'action': action, 'args': args})
        for database, operator in ((origin_db, 'owner'), (branch_db, 'branch-owner')):
            send(database, 'create_queue', queue='mail', operator=operator, **self.queue_args)
        send(origin_db, 'bind_publisher', queue='mail', operator='owner', publisher='sender')
        send(origin_db, 'grant_consumer', queue='mail', operator='owner', **self.origin_worker,
             can_dispose=True, expires=100)
        send(branch_db, 'grant_consumer', queue='mail', operator='branch-owner',
             **self.branch_worker, can_dispose=True, expires=100)
        send(origin_db, 'publish', queue='mail', publisher='sender', message='m1',
             body={'content': 'first'})
        send(origin_db, 'publish', queue='mail', publisher='sender', message='m2',
             body={'content': 'second'})
        send(origin_db, 'delegate', queue='mail', operator='owner', delegation='delegation-1',
             branch='branch', exchange=str(exchange),
             messages=[{'message': 'm1', 'contract': 'autonomous'},
                       {'message': 'm2', 'contract': 'autonomous'}])
        send(branch_db, 'import_handoff', delegation='delegation-1', exchange=str(exchange))
        first = send(branch_db, 'delegated_offer', delegation='delegation-1', message='m1',
                     **self.branch_worker, inbox='m1.consumer')
        send(origin_db, 'import_dispatch_evidence', delegation='delegation-1', message='m1',
             receipt=first['receipt'])
        send(branch_db, 'delegated_dispose', delegation='delegation-1', receipt=first['receipt'],
             revision=1, **self.branch_worker, disposition='complete')
        send(origin_db, 'import_receipt', delegation='delegation-1', message='m1',
             receipt=first['receipt'])
        pending = send(branch_db, 'delegated_offer', delegation='delegation-1', message='m2',
                       **self.branch_worker, inbox='m2.consumer')
        send(branch_db, 'return_delegation', delegation='delegation-1')
        send(origin_db, 'import_dispatch_evidence', delegation='delegation-1', message='m2',
             receipt=pending['receipt'])
        send(origin_db, 'import_return', delegation='delegation-1', message='m1')
        send(origin_db, 'import_return', delegation='delegation-1', message='m2')

    def _outstanding(self, database):
        # Outstanding work identified per message with its readiness tick; the leased-vs-ready
        # distinction reflects whether evidence of a real dispatch exists, not different work.
        with open_db(database, readonly=True) as db:
            return sorted((row['message'], row['ready_at'])
                          for row in db.execute("SELECT message,ready_at FROM messages "
                                               "WHERE state!='completed'"))

    def _total_attempts(self, database):
        with open_db(database, readonly=True) as db:
            return db.execute('SELECT count(*) FROM attempts').fetchone()[0]


class RetryClockTests(TwoQueueScenario):
    def setUp(self):
        super().setUp()
        self.create_queues()
        self.publish_pair()
        self.delegate_pair('autonomous', 'autonomous')
        first = self.branch_offer('delegation-1', 'm1', 'm1.consumer')
        self.first_receipt = first['receipt']
        self.origin('import_dispatch_evidence', delegation='delegation-1', message='m1',
                    receipt=self.first_receipt)
        self.branch('delegated_dispose', delegation='delegation-1', receipt=self.first_receipt,
                    revision=1, **self.branch_worker, disposition='complete')
        self.origin('import_receipt', delegation='delegation-1', message='m1',
                    receipt=self.first_receipt)

    def test_dispatched_before_crash_uses_original_deadline_for_second_receipt(self):
        offer = self.branch_offer('delegation-1', 'm2', 'm2.consumer')
        second_receipt = offer['receipt']
        self.branch('return_delegation', delegation='delegation-1')
        # Returning the delegation withdraws the branch's consumer authority: it can no longer
        # dispose even a receipt it really issued, and that denial cannot settle anything.
        revoked = self.branch('delegated_dispose', delegation='delegation-1',
                              receipt=second_receipt, revision=1, **self.branch_worker,
                              disposition='complete')
        self.assertIn(revoked['status'], ('delegation_inactive', 'grant_inactive'))
        self.origin('import_dispatch_evidence', delegation='delegation-1', message='m2',
                    receipt=second_receipt)
        self.origin('import_return', delegation='delegation-1', message='m1')
        self.origin('import_return', delegation='delegation-1', message='m2')

        # Visibility of 4 expires at tick 4 and retry delay 2 makes the message visible again at 6.
        expired = self.origin('advance', tick=4)['expired']
        self.assertEqual(expired, [{'receipt': second_receipt, 'message_state': 'ready',
                                    'ready_at': 6}])
        self.assertEqual(self.origin_offer()['status'], 'nothing_visible')
        self.origin('advance', tick=6)
        redelivery = self.origin_offer()
        self.assertEqual((redelivery['message'], redelivery['attempt']), ('m2', 2))
        self.assertEqual(redelivery['expires_at'], 10)
        self.assertEqual(self.origin('dispose', queue='mail', **self.origin_worker,
                                     receipt=redelivery['receipt'], revision=1,
                                     disposition='complete')['status'], 'completed')

        # A late branch receipt on the revoked delegation cannot deduct another attempt, settle the
        # new receipt, or bring the completed message back to ready.
        stale = {'receipt': second_receipt, 'delegation': 'delegation-1', 'queue': 'mail',
                 'message': 'm2', 'cycle': 1, 'attempt': 1, 'disposition': 'complete',
                 'decided_at': 9}
        write_json_file(self.exchange / 'receipts' / f'{second_receipt}.json', stale)
        self.assertEqual(self.origin('import_receipt', delegation='delegation-1', message='m2',
                                     receipt=second_receipt)['status'], 'receipt_not_current')
        message = next(row for row in self.view(self.origin_db, 'messages') if row['message'] == 'm2')
        self.assertEqual(message['state'], 'completed')
        self.assertEqual(len([row for row in self.view(self.origin_db, 'attempts')
                              if row['message'] == 'm2']), 2)
        self.assert_replay(self.origin_db, self.branch_db)

    def test_reclaimed_item_keeps_origin_clock_and_first_attempt_budget(self):
        # The branch returns m2 without dispatching it; an independent probe merely shares bytes.
        probe_db = self.origin_db.parent / 'probe.sqlite'
        probe_serial = 0
        def probe(action, **args):
            nonlocal probe_serial
            probe_serial += 1
            return submit(probe_db, {'id': f'probe-{probe_serial:03}', 'action': action, 'args': args})
        probe('create_queue', queue='mail', operator='probe-owner', **self.queue_args)
        probe('bind_publisher', queue='mail', operator='probe-owner', publisher='probe-sender')
        probe('publish', queue='mail', publisher='probe-sender', message='probe-1',
              body={'content': 'second'})
        probe('grant_consumer', queue='mail', operator='probe-owner', actor='pat',
              grant='probe-grant', can_dispose=True, expires=100)
        probe('offer', queue='mail', actor='pat', grant='probe-grant',
              exchange=str(self.exchange), inbox='m2.consumer')

        self.branch('return_delegation', delegation='delegation-1')
        self.assertEqual(self.origin('import_return', delegation='delegation-1',
                                     message='m2')['status'], 'delegation_reclaimed')
        # Move time forward past the stale handoff material: the reclaimed item is immediately
        # visible and its deadline is computed from the origin's own offer, not from old ticks.
        self.origin('advance', tick=5)
        first = self.origin_offer()
        self.assertEqual((first['message'], first['attempt'], first['offered_at'],
                          first['expires_at']), ('m2', 1, 5, 9))
        self.assertEqual(self.origin('dispose', queue='mail', **self.origin_worker,
                                     receipt=first['receipt'], revision=1,
                                     disposition='complete')['status'], 'completed')

        # Returned materials arriving later cannot touch the settled message or spend attempt 2.
        message = next(row for row in self.view(self.origin_db, 'messages') if row['message'] == 'm2')
        self.assertEqual(message['state'], 'completed')
        self.assertEqual([(row['number'], row['state'])
                          for row in self.view(self.origin_db, 'attempts') if row['message'] == 'm2'],
                         [(1, 'completed')])
        self.assert_replay(self.origin_db, self.branch_db, probe_db)


class LegacyQueueScenario(Scenario):
    """The original single-queue visibility and disposition behaviour."""

    def setUp(self):
        super().setUp()
        self.op = {'queue': 'mail', 'operator': 'queue-owner'}
        self.worker = {'grant': 'worker-grant', 'actor': 'sam'}
        self.inspector = {'grant': 'inspector-grant', 'actor': 'sam'}
        result = self.send('create_queue', **self.op, visibility=4, maximum=10, attempts=2, retry_delay=2)
        self.assertEqual(result['status'], 'queue_created')
        self.send('bind_publisher', **self.op, publisher='sender')
        self.send('grant_consumer', **self.op, **self.worker, expires=100, can_dispose=True)
        self.send('grant_inspection', **self.op, **self.inspector, expires=100)

    def publish(self, key='shipment', body=('details',)):
        return self.send('publish', queue='mail', publisher='sender', message=key, body=body)

    def offer(self, **override):
        return self.send('offer', queue='mail', **(self.worker | override))

    def attempt(self, kind, offer, **args):
        identity = {'receipt': offer['receipt'], 'revision': offer['revision']}
        return self.send(kind, **(identity | self.worker | args))


class LegacyDeliveryTests(LegacyQueueScenario):
    def test_visibility_recovery_keeps_successor_safe_from_late_receipt(self):
        self.publish()
        first = self.offer()
        renewal = self.attempt('extend', first, until=8)
        self.assertEqual(renewal['expires_at'], 8)
        self.assertEqual(self.attempt('dispose', first, disposition='complete')['status'], 'stale_revision')
        self.assertFalse(self.send('advance', tick=4)['expired'])
        self.assertEqual(self.offer()['status'], 'nothing_visible')
        outcome = self.send('advance', tick=8)
        self.assertEqual(outcome['expired'], [{'receipt': first['receipt'], 'message_state': 'ready', 'ready_at': 10}])
        self.assertEqual(self.offer()['next_ready_at'], 10)
        self.send('advance', tick=10)
        second = self.offer()
        self.assertEqual(second['attempt'], 2)
        self.assertNotEqual(second['receipt'], first['receipt'])
        self.assertEqual(self.attempt('dispose', renewal, disposition='complete')['status'], 'receipt_not_current')
        self.assertEqual(self.attempt('dispose', second, disposition='complete')['status'], 'completed')
        self.assert_replay()

    def test_inspection_and_destruction_have_independent_grants_for_same_receipt(self):
        self.publish(body={'sensitive': 'label'})
        offer = self.offer()
        shared = {'receipt': offer['receipt'], 'revision': 1, 'actor': 'sam',
                  'inspection': 'same-input', 'disposition': 'complete'}
        inspection = self.send('inspect', **shared, grant='inspector-grant')
        self.assertEqual(inspection['state'], 'active')
        self.assertNotIn('body', inspection)
        self.assertEqual(self.send('dispose', **shared, grant='inspector-grant')['status'], 'consumer_grant_required')
        self.assertEqual(self.send('inspect', **shared, grant='worker-grant')['status'], 'inspection_grant_required')
        self.assertEqual(self.view('dispositions'), [])
        self.assertEqual(self.send('dispose', **shared, grant='worker-grant')['status'], 'completed')
        self.assertEqual(self.view('inspections')[0]['observed_state'], 'active')
        self.assertEqual(self.view('messages')[0]['state'], 'completed')
        self.assert_replay()

    def test_quarantine_redrive_recovers_with_new_cycle_and_preserves_history(self):
        self.publish()
        offer = self.offer()
        self.assertEqual(self.attempt('dispose', offer, disposition='reject')['reason'], 'consumer_rejected')
        self.assertEqual(self.offer()['status'], 'nothing_visible')
        self.assertEqual(self.send('redrive', **self.op, message='shipment', cycle=2)['status'], 'quarantine_cycle_mismatch')
        self.assertEqual(self.send('redrive', **self.op, message='shipment', cycle=1)['cycle'], 2)
        new_offer = self.offer()
        self.assertEqual((new_offer['cycle'], new_offer['attempt']), (2, 1))
        self.assertEqual(self.attempt('dispose', offer, disposition='complete')['status'], 'receipt_not_current')
        self.assertEqual(self.attempt('dispose', new_offer, disposition='complete')['message_state'], 'completed')
        self.assertEqual(self.view('quarantines')[0]['released_at'], 0)
        self.assert_replay()

    def test_retries_exhaust_at_effective_expiration_tick_after_clock_jump(self):
        self.publish()
        first = self.offer()
        self.assertEqual(self.attempt('dispose', first, disposition='retry')['ready_at'], 2)
        self.send('advance', tick=2)
        second = self.offer()
        self.assertEqual(second['expires_at'], 6)
        result = self.send('advance', tick=17)
        self.assertEqual(result['expired'][0]['reason'], 'attempts_exhausted')
        self.assertEqual(self.view('quarantines')[0]['quarantined_at'], 6)
        self.assertEqual(self.send('advance', tick=17)['expired'], [])
        self.assert_replay()

    def test_extension_limits_are_original_offer_bound_and_rollback(self):
        self.publish()
        offer = self.offer()
        self.assertEqual(self.attempt('extend', offer, until=4)['status'], 'extension_does_not_advance')
        self.assertEqual(self.attempt('extend', offer, until=11)['status'], 'extension_limit')
        self.assertEqual(self.view('visibility_events'), [])
        renewal = self.attempt('extend', offer, until=9)
        self.send('advance', tick=6)
        self.assertEqual(self.attempt('extend', renewal, until=15)['latest'], 10)
        self.assertEqual(self.attempt('extend', renewal, until=10)['revision'], 3)
        self.assertEqual([row['old_deadline'] for row in self.view('visibility_events')], [4, 9])
        self.assert_replay()

    def test_grant_revocation_blocks_old_attempt_even_after_same_actor_regrant(self):
        self.publish()
        first = self.offer()
        self.send('revoke_grant', **self.op, kind='consumer', grant='worker-grant')
        self.assertEqual(self.attempt('dispose', first, disposition='complete')['status'], 'grant_inactive')
        self.send('grant_consumer', **self.op, actor='sam', grant='replacement', expires=100, can_dispose=True)
        self.assertEqual(self.attempt('dispose', first, disposition='complete', grant='replacement')['status'], 'receipt_owner_mismatch')
        self.send('advance', tick=6)
        second = self.offer(grant='replacement')
        self.assertEqual(self.attempt('dispose', second, disposition='complete', grant='replacement')['status'], 'completed')
        self.assert_replay()

    def test_competing_workers_receive_only_one_offer(self):
        from concurrent.futures import ThreadPoolExecutor
        self.publish()
        self.send('grant_consumer', **self.op, actor='other', grant='other', can_dispose=True, expires=100)
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(self.offer), pool.submit(self.offer, actor='other', grant='other')]
            results = [job.result() for job in jobs]
        self.assertCountEqual([result['status'] for result in results], ['offered', 'nothing_visible'])
        self.assertEqual(len(self.view('attempts')), 1)
        self.assert_replay()


class LegacyIntakeTests(LegacyQueueScenario):
    def test_publisher_binding_and_payload_identity(self):
        self.send('bind_publisher', **self.op, publisher='sender', enabled=False)
        self.assertEqual(self.publish()['status'], 'publisher_not_bound')
        self.send('bind_publisher', **self.op, publisher='sender')
        self.assertEqual(self.publish()['status'], 'published')
        self.assertEqual(self.publish()['status'], 'publish_duplicate')
        self.assertEqual(self.publish(body='wrong')['status'], 'message_conflict')
        self.assertEqual(len(self.view('messages')), 1)
        self.assert_replay()

    def test_pause_blocks_new_offers_but_honors_current_disposition(self):
        self.publish('a')
        self.publish('b')
        offer = self.offer()
        self.assertEqual(offer['message'], 'a')
        self.send('pause_offers', **self.op, paused=True)
        self.assertEqual(self.offer()['status'], 'offers_paused')
        self.assertEqual(self.attempt('dispose', offer, disposition='complete')['status'], 'completed')
        self.send('pause_offers', **self.op, paused=False)
        self.assertEqual(self.offer()['message'], 'b')
        self.assert_replay()


if __name__ == '__main__':
    unittest.main()
