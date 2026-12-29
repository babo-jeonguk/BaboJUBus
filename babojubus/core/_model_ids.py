"""Syntax of requested and reported model and effort IDs. It says nothing about which ones exist."""

from typing import Annotated

from pydantic import StringConstraints


ModelId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")]
EffortId = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{0,31}$")]
