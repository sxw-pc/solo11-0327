from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from leasequeue import delivery
from leasequeue.storage import audit, open_db, projection, submit

from .support import Scenario


class QueueScenario(Scenario):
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


class DeliveryTests(QueueScenario):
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
        self.publish()
        self.send('grant_consumer', **self.op, actor='other', grant='other', can_dispose=True, expires=100)
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(self.offer), pool.submit(self.offer, actor='other', grant='other')]
            results = [job.result() for job in jobs]
        self.assertCountEqual([result['status'] for result in results], ['offered', 'nothing_visible'])
        self.assertEqual(len(self.view('attempts')), 1)
        self.assert_replay()


class IntakeTests(QueueScenario):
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

    def test_read_only_consumer_can_renew_but_cannot_release(self):
        self.publish()
        self.send('grant_consumer', **self.op, actor='reader', grant='reader', expires=3)
        first = self.offer(actor='reader', grant='reader')
        self.assertEqual(self.attempt('dispose', first, disposition='retry', actor='reader', grant='reader')['status'],
                         'disposition_scope_required')
        self.assertEqual(self.attempt('extend', first, actor='reader', grant='reader', until=6)['status'], 'extended')
        self.send('advance', tick=3)
        self.assertEqual(self.attempt('extend', first, actor='reader', grant='reader', until=8)['status'], 'grant_inactive')
        self.assert_replay()

    def test_payload_inspection_scope_expires_at_exact_tick(self):
        self.publish(body={'sealed': 'label'})
        first = self.offer()
        args = {'receipt': first['receipt'], 'actor': 'operator', 'grant': 'full'}
        self.send('grant_inspection', **self.op, actor='operator', grant='full', expires=2, include_payload=True)
        self.assertEqual(self.send('inspect', **args, inspection='before')['body'], {'sealed': 'label'})
        self.send('advance', tick=2)
        self.assertEqual(self.send('inspect', **args, inspection='after')['status'], 'grant_inactive')
        self.assertEqual(len(self.view('inspections')), 1)
        self.assert_replay()


class TwoDeskScenario(unittest.TestCase):
    """A primary desk and an edge desk run the same program against two real SQLite
    databases. They never read each other's database and never share a transaction:
    the only coordination is actual JSON files inside one exchange directory. Both
    desks hold the same leases (same deterministic receipts) and may both continue
    them, so renewals share one budget: renewal_credit extra ticks in total."""

    queue_args = dict(visibility=4, maximum=8, attempts=2, retry_delay=2, renewal_credit=3)

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name).resolve()
        self.exchange = root / 'exchange'
        self.primary_db = root / 'primary.sqlite'
        self.edge_db = root / 'edge.sqlite'
        self.serial = 0
        self.operator = {'queue': 'mail', 'operator': 'owner'}
        self.worker = {'grant': 'worker-grant', 'actor': 'sam'}
        self.receipts = {}

    def send(self, database, action, *, request_id=None, **args):
        self.serial += 1
        raw = {'id': request_id or f'command-{self.serial:03}', 'action': action, 'args': args}
        return submit(database, raw)

    def primary(self, action, **args):
        return self.send(self.primary_db, action, **args)

    def edge(self, action, **args):
        return self.send(self.edge_db, action, **args)

    def view(self, database, table):
        with open_db(database, readonly=True) as db:
            return projection(db, table)

    def attempt_row(self, database, receipt):
        found = [row for row in self.view(database, 'attempts') if row['receipt'] == receipt]
        self.assertEqual(len(found), 1)
        return found[0]

    def assert_replay(self):
        for database in (self.primary_db, self.edge_db):
            report = audit(database)
            self.assertTrue(report['verified'], report)
            self.assertEqual(report['differences'], [])

    def boot_desks(self, extra_messages=()):
        for desk in (self.primary, self.edge):
            self.assertEqual(desk('create_queue', **self.operator, **self.queue_args)['status'],
                             'queue_created')
            desk('bind_publisher', **self.operator, publisher='sender')
            desk('grant_consumer', **self.operator, **self.worker, expires=100, can_dispose=True)
            for name in ('P', 'Q', *extra_messages):
                self.assertEqual(desk('publish', queue='mail', publisher='sender', message=name,
                                      body={'content': name})['status'], 'published')
            for name in ('P', 'Q'):
                offer = desk('offer', queue='mail', **self.worker)
                self.assertEqual(offer['status'], 'offered')
                self.assertEqual(offer['message'], name)
                self.assertEqual((offer['revision'], offer['expires_at']), (1, 4))
                self.receipts.setdefault(name, offer['receipt'])
                self.assertEqual(self.receipts[name], offer['receipt'])

    def renew(self, desk, receipt, revision, until, **kwargs):
        return desk('extend', queue='mail', **self.worker, receipt=receipt, revision=revision,
                    until=until, exchange=str(self.exchange), **kwargs)

    def claim(self, desk, receipt, revision):
        return desk('import_renewal', exchange=str(self.exchange), receipt=receipt, revision=revision)


class SharedRenewalBudgetTests(TwoDeskScenario):
    def test_orphaned_renewal_file_still_occupies_the_shared_budget(self):
        self.boot_desks()
        p, q = self.receipts['P'], self.receipts['Q']
        self.primary('advance', tick=2)
        # At tick 2 the primary truly writes the first item — the file proposing P to 7 —
        # then its process exits before the local commit, so no receipt is ever returned.
        original = delivery.write_exchange_file

        def crash_after_write(path, record):
            original(path, record)
            raise RuntimeError('simulated process exit')

        delivery.write_exchange_file = crash_after_write
        try:
            with self.assertRaises(RuntimeError):
                self.renew(self.primary, p, 1, 7, request_id='renew-p')
        finally:
            delivery.write_exchange_file = original
        path = self.exchange / 'renewals' / f'{p}-2.json'
        self.assertTrue(path.exists())
        record = json.loads(path.read_text(encoding='utf-8'))
        self.assertEqual((record['old_deadline'], record['new_deadline'], record['extra']), (4, 7, 3))
        # The local transaction rolled back: no attempt change and no budget row.
        attempt = self.attempt_row(self.primary_db, p)
        self.assertEqual((attempt['revision'], attempt['expires_at']), (1, 4))
        self.assertEqual(self.view(self.primary_db, 'shared_renewals'), [])
        # Recovery: the caller got no receipt, so it retries the same request. The durable
        # file — not the lost local commit — is what exclusively occupies the 3 ticks, so
        # the retry records exactly that one renewal and nothing more.
        self.primary('advance', tick=3)
        renewed = self.renew(self.primary, p, 1, 7, request_id='renew-p')
        self.assertEqual(renewed['status'], 'extended')
        self.assertEqual((renewed['revision'], renewed['expires_at']), (2, 7))
        self.assertEqual(self.renew(self.primary, p, 1, 7, request_id='renew-p'), renewed)
        self.assertEqual(len(self.view(self.primary_db, 'shared_renewals')), 1)
        # With the first item independently holding the 3 ticks, the primary can only
        # refuse to renew Q.
        refused = self.renew(self.primary, q, 1, 7)
        self.assertEqual(refused['status'], 'renewal_budget_exceeded')
        self.assertEqual(refused['occupied'], 3)
        # The edge receives the P file at its own tick 3 and really renews P.
        self.edge('advance', tick=3)
        imported = self.claim(self.edge, p, 2)
        self.assertEqual(imported['status'], 'renewal_imported')
        edge_attempt = self.attempt_row(self.edge_db, p)
        self.assertEqual((edge_attempt['revision'], edge_attempt['expires_at']), (2, 7))
        # Q was never renewed: it expires at 4 and gets a real new receipt at 6, while P
        # stays leased until 7 on both desks.
        expired = self.primary('advance', tick=4)['expired']
        self.assertEqual(expired, [{'receipt': q, 'message_state': 'ready', 'ready_at': 6}])
        self.primary('advance', tick=6)
        offer = self.primary('offer', queue='mail', **self.worker)
        self.assertEqual(offer['status'], 'offered')
        self.assertEqual(offer['message'], 'Q')
        self.assertNotEqual(offer['receipt'], q)
        self.assertEqual((offer['attempt'], offer['expires_at']), (2, 10))
        self.assertEqual(self.primary('offer', queue='mail', **self.worker)['status'], 'nothing_visible')
        self.assert_replay()

    def test_unclaimed_edge_renewal_keeps_primary_budget_bounded(self):
        self.boot_desks(extra_messages=('R',))
        p, q = self.receipts['P'], self.receipts['Q']
        # The edge definitively renews P to 7 and writes the result, then exits before any
        # receipt reaches its caller.
        self.edge('advance', tick=2)
        first = self.renew(self.edge, p, 1, 7, request_id='edge-renew-p')
        self.assertEqual(first['status'], 'extended')
        # Resending the renewal under the original number returns the stored receipt and
        # deducts nothing more.
        self.assertEqual(self.renew(self.edge, p, 1, 7, request_id='edge-renew-p'), first)
        self.assertEqual(len(self.view(self.edge_db, 'shared_renewals')), 1)
        # The primary normally processes other messages until it claims P's real result.
        self.primary('advance', tick=2)
        offer = self.primary('offer', queue='mail', **self.worker)
        self.assertEqual(offer['message'], 'R')
        done = self.primary('dispose', queue='mail', **self.worker, receipt=offer['receipt'],
                            revision=1, disposition='complete')
        self.assertEqual(done['status'], 'completed')
        claimed = self.claim(self.primary, p, 2)
        self.assertEqual(claimed['status'], 'renewal_imported')
        self.assertEqual((claimed['revision'], claimed['expires_at']), (2, 7))
        # The temporarily missing receipt cannot raise Q's usable budget.
        refused = self.renew(self.primary, q, 1, 7)
        self.assertEqual(refused['status'], 'renewal_budget_exceeded')
        self.assertEqual(refused['occupied'], 3)
        # The old revision cannot complete the already renewed P.
        stale = self.primary('dispose', queue='mail', **self.worker, receipt=p, revision=1,
                             disposition='complete')
        self.assertEqual(stale['status'], 'stale_revision')
        # Re-claiming the same file deducts nothing more either.
        self.assertEqual(self.claim(self.primary, p, 2)['status'], 'renewal_duplicate')
        self.assertEqual(self.renew(self.primary, q, 1, 7)['occupied'], 3)
        self.assert_replay()

    def test_plain_renewal_without_exchange_stays_unmetered(self):
        self.boot_desks()
        p = self.receipts['P']
        renewed = self.primary('extend', queue='mail', **self.worker, receipt=p, revision=1, until=7)
        self.assertEqual(renewed['status'], 'extended')
        self.assertNotIn('renewal', renewed)
        self.assertEqual(self.view(self.primary_db, 'shared_renewals'), [])
        self.assertFalse(self.exchange.exists())
        self.assert_replay()


class ReturnedBudgetTests(TwoDeskScenario):
    def test_completion_returns_budget_and_stale_material_cannot_retake_it(self):
        self.boot_desks()
        p, q = self.receipts['P'], self.receipts['Q']
        self.edge('advance', tick=2)
        self.assertEqual(self.renew(self.edge, p, 1, 7)['status'], 'extended')
        self.primary('advance', tick=2)
        self.assertEqual(self.claim(self.primary, p, 2)['status'], 'renewal_imported')
        # While P holds the 3 ticks the primary can only refuse Q; Q then really expires
        # at 4 and is dispatched again with a real new receipt at 6.
        self.assertEqual(self.renew(self.primary, q, 1, 7)['status'], 'renewal_budget_exceeded')
        self.primary('advance', tick=4)
        self.primary('advance', tick=6)
        offer = self.primary('offer', queue='mail', **self.worker)
        self.assertEqual(offer['message'], 'Q')
        self.assertNotEqual(offer['receipt'], q)
        # P actually completes at the new revision on the edge; the primary recovers the
        # final state from the other end and the 3 ticks are returned.
        done = self.edge('dispose', queue='mail', **self.worker, receipt=p, revision=2,
                         disposition='complete', exchange=str(self.exchange))
        self.assertEqual(done['status'], 'completed')
        self.assertTrue((self.exchange / 'settlements' / f'{p}.json').exists())
        settled = self.primary('import_settlement', exchange=str(self.exchange), receipt=p)
        self.assertEqual(settled['status'], 'settlement_imported')
        self.assertEqual(settled['message_state'], 'completed')
        self.assertEqual(self.attempt_row(self.primary_db, p)['state'], 'completed')
        self.assertEqual(self.view(self.primary_db, 'shared_renewals')[0]['state'], 'returned')
        # Old P material arriving again cannot take the returned budget back.
        self.assertEqual(self.claim(self.primary, p, 2)['status'], 'renewal_duplicate')
        self.assertEqual(self.primary('import_settlement', exchange=str(self.exchange),
                                      receipt=p)['status'], 'settlement_duplicate')
        # Q's legitimate new receipt really renews now, and exactly the 3 ticks fit.
        renewed = self.renew(self.primary, offer['receipt'], 1, 13)
        self.assertEqual(renewed['status'], 'extended')
        self.assertEqual(renewed['expires_at'], 13)
        over = self.renew(self.primary, offer['receipt'], 2, 14)
        self.assertEqual(over['status'], 'renewal_budget_exceeded')
        self.assertEqual(over['occupied'], 3)
        self.assert_replay()

    def test_timeout_settlement_retries_from_the_real_expiration_tick(self):
        self.boot_desks()
        p, q = self.receipts['P'], self.receipts['Q']
        self.edge('advance', tick=2)
        self.renew(self.edge, p, 1, 7)
        self.primary('advance', tick=2)
        self.claim(self.primary, p, 2)
        # P's renewed lease times out at 7: the retry is computed from the real expiration
        # tick, not from the original deadline.
        expired = self.primary('advance', tick=7, exchange=str(self.exchange))['expired']
        self.assertEqual(expired, [
            {'receipt': q, 'message_state': 'ready', 'ready_at': 6},
            {'receipt': p, 'message_state': 'ready', 'ready_at': 9,
             'settlement': str(self.exchange / 'settlements' / f'{p}.json')},
        ])
        # The edge recovers the final state: P closed at its real deadline, retry at 9.
        settled = self.edge('import_settlement', exchange=str(self.exchange), receipt=p)
        self.assertEqual(settled['status'], 'settlement_imported')
        self.assertEqual(settled['ready_at'], 9)
        edge_attempt = self.attempt_row(self.edge_db, p)
        self.assertEqual((edge_attempt['state'], edge_attempt['closed_at']), ('expired', 7))
        # Both desks returned the 3 ticks.
        for database in (self.primary_db, self.edge_db):
            states = [row['state'] for row in self.view(database, 'shared_renewals')]
            self.assertEqual(states, ['returned'])
        # P's second dispatch really happens at 9 on the primary.
        self.primary('advance', tick=9)
        first = self.primary('offer', queue='mail', **self.worker)
        self.assertEqual((first['message'], first['attempt']), ('Q', 2))
        second = self.primary('offer', queue='mail', **self.worker)
        self.assertEqual((second['message'], second['attempt']), ('P', 2))
        self.assert_replay()

