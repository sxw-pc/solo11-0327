from concurrent.futures import ThreadPoolExecutor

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

