"""Node enrollment and identity v1: the values both ends of the Hub connection must agree on."""

import re
from collections.abc import Mapping
from typing import Any, Final


PROTOCOL_VERSION: Final[int] = 1
CREDENTIAL_PATTERN: Final = re.compile(r"cred_[A-Za-z0-9_-]{43}\Z")
IDENTITY_PATTERN: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")  # Hub and node IDs
ENROLL_PATH: Final = "/hub/v1/nodes/enroll"
WHOAMI_PATH: Final = "/hub/v1/nodes/whoami"
RENEW_PATH: Final = "/hub/v1/nodes/renew"
RENEWAL_HEADER: Final = "BB-Renewal"
GENERATION_HEADER: Final = "BB-Generation"
LEASE_HEADER: Final = "BB-Lease"
SERVER_TIME_HEADER: Final = "BB-Server-Time"
EXPIRES_AT_HEADER: Final = "BB-Expires-At"
CREDENTIAL_LIFETIME_MIN_DAYS: Final = 30
CREDENTIAL_LIFETIME_MAX_DAYS: Final = 365
CREDENTIAL_LIFETIME_DEFAULT_DAYS: Final = 90
_SECONDS_PER_DAY: Final = 86400
_MAX_TIMESTAMP: Final = 10**19 - 1


def valid_node_credential_lease(record: Mapping[str, Any]) -> bool:
    """Accept a legacy record or a whole 30–365 day managed lease."""
    if "expires_at" not in record:
        return True
    issued_at = record.get("issued_at")
    expires_at = record["expires_at"]
    if type(issued_at) is not int or type(expires_at) is not int:
        return False
    if issued_at < 0 or not issued_at < expires_at <= _MAX_TIMESTAMP:
        return False
    duration = expires_at - issued_at
    if duration % _SECONDS_PER_DAY:
        return False
    return CREDENTIAL_LIFETIME_MIN_DAYS <= duration // _SECONDS_PER_DAY <= CREDENTIAL_LIFETIME_MAX_DAYS
