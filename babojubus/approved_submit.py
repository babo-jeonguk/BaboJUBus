"""Verified approved submission preview and live dispatch."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .prepare import manifest
from . import runtime
from .dispatch._dispatch_target import cli_expected_destination
from .configuration.settings import Config
from .prepare.manifest import ApprovedSubmission


@dataclass(frozen=True)
class VerifiedSubmit:
    """One approved submission whose verified task copies cannot be replaced after verification."""

    _approved: ApprovedSubmission = field(repr=False)

    def preview(self) -> dict[str, Any]:
        send_args = self._approved.send_args()
        tasks = send_args["tasks"]
        return {
            "verified": True,
            "tasks": [task.model_dump(mode="json") for task in tasks],
            "send_args": {
                **send_args,
                "tasks": [task.model_dump(mode="json") for task in tasks],
                "destination": send_args["destination"].public(),
            },
        }

    async def send(self) -> dict[str, Any]:
        send_args = self._approved.send_args()
        config_path = Path(self._approved.bindings.config)
        config = Config.load_verified(config_path)
        expected_destination = cli_expected_destination(config, config_path, send_args["destination"])
        dispatcher = runtime.select_dispatcher(
            config, config_path=config_path, expected_destination=expected_destination,
        )
        return await dispatcher.batch_send(**send_args)


def verify(
    work: Path,
    digest: str,
    *,
    cli: str,
    config: str,
    batch_id: str,
    worker: str | None,
    channel: str,
) -> VerifiedSubmit:
    """Verify an approved manifest and return preview/send operations bound to its copies."""
    approved = manifest.load_approved_manifest(
        work, digest, cli=cli, config=config, batch_id=batch_id, worker=worker, channel=channel,
    )
    return VerifiedSubmit(approved)
