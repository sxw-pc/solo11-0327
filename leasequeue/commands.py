from functools import partial

from . import authority, delivery, intake, settlement

HANDLERS = {
    'create_queue': intake.create,
    'bind_publisher': intake.publisher,
    'pause_offers': intake.pause,
    'publish': intake.publish,
    'grant_consumer': partial(authority.issue, kind='consumer'),
    'grant_inspection': partial(authority.issue, kind='inspection'),
    'revoke_grant': authority.revoke,
    'offer': delivery.offer,
    'extend': delivery.extend,
    'advance': delivery.advance,
    'inspect': settlement.inspect,
    'dispose': settlement.dispose,
    'redrive': settlement.redrive,
    'delegate': delivery.delegate,
    'import_handoff': delivery.import_handoff,
    'register_intent': delivery.register_intent,
    'delegated_offer': delivery.delegated_offer,
    'delegated_dispose': settlement.delegated_dispose,
    'return_delegation': settlement.return_delegation,
    'import_dispatch_evidence': settlement.import_dispatch_evidence,
    'import_return': settlement.import_return,
    'import_receipt': settlement.import_receipt,
}
