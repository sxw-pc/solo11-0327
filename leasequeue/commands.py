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
    'import_renewal': delivery.import_renewal,
    'advance': delivery.advance,
    'inspect': settlement.inspect,
    'dispose': settlement.dispose,
    'import_settlement': settlement.import_settlement,
    'redrive': settlement.redrive,
}

