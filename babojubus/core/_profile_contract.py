"""Profile identity and catalog size shared by tasks, the catalog loader and the Hub client."""

from typing import Annotated, Final

from pydantic import StringConstraints


ProfileId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$")]
MAX_PROFILES_BYTES: Final = 64 * 1024
