"""Node enrollment and identity v1: the values both ends of the Hub connection must agree on."""

import re
from typing import Final


PROTOCOL_VERSION: Final[int] = 1
CREDENTIAL_PATTERN: Final = re.compile(r"cred_[A-Za-z0-9_-]{43}\Z")
ENROLL_PATH: Final = "/hub/v1/nodes/enroll"
WHOAMI_PATH: Final = "/hub/v1/nodes/whoami"
