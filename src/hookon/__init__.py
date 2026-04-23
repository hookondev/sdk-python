"""hookon, Tier-2 reconciliation client for Python.

Call ``hookon.ack(event.id)`` inside your webhook handler. Hookon polls your
provider's deliveries API and cross-references your acks; an event the
provider says was delivered but that never acked here is a silent drop.
"""

from ._client import Hookon, HookonError

__all__ = ["Hookon", "HookonError"]
__version__ = "0.1.0"
