"""Bind Dispatcher destinations and decide which Worker a submission goes to, before opening work resources."""

import asyncio
import hashlib
import json
import os
from collections.abc import Callable, Set
from dataclasses import dataclass
from pathlib import Path
from typing import Any, get_args

from ._destination import Destination, Remote, Standalone, require_supplied_destination
from ._dispatcher_contract import WorkerDirectory, WorkerSelection
from ..core import _work_protocol
from ..core._delivery import Channel
from ..core.config import Config, identifier
from ..core.errors import BridgeError, BridgeRejection, PublicBridgeError


@dataclass(frozen=True)
class LocalTarget:
    destination: Standalone
    database: str


def resolve_standalone_database(config: Config) -> str:
    """Resolve a standalone database path once for queue identity and store binding."""
    return str(Path(config.database).resolve(strict=False))


def standalone_destination(
    config_path: str, config: Config, *, resolved_database: str | None = None,
) -> Standalone:
    """Derive a stable local queue/config identity without exposing either path."""
    canonical_config = str(Path(config_path).resolve(strict=False))
    if resolved_database is None:
        resolved_database = resolve_standalone_database(config)
    payload = json.dumps(
        [canonical_config, resolved_database], ensure_ascii=False, separators=(",", ":"),
    ).encode("utf-8")
    identity = hashlib.sha256(b"babojubus-standalone-destination-v1\x00" + payload).hexdigest()
    return Standalone(identity)


def _current_remote(config: Config, config_path: str | os.PathLike[str]) -> Remote:
    from .remote import bound_destination
    return bound_destination(config, config_path)


def _confirm_remote(
    config: Config, config_path: str | os.PathLike[str], expected: Remote, mismatch: ValueError,
) -> Remote:
    current = _current_remote(config, config_path)
    if current != expected:
        raise mismatch
    return current


def destination_for_manifest(config: Config, config_path: str) -> Destination:
    if config.mode == "remote":
        return _current_remote(config, config_path)
    if config.mode != "standalone":
        raise ValueError("Hub mode configuration cannot approve a local Dispatcher manifest.")
    return standalone_destination(config_path, config)


def bind_approval(config: Config, config_path: str, expected: Destination | None) -> Destination:
    """Resolve an offline approval. A missing destination denotes a legacy manifest."""
    if isinstance(expected, Remote):
        if config.mode != "remote":
            raise ValueError("Approved remote destination does not match this configuration.")
        return _confirm_remote(
            config, config_path, expected,
            ValueError("Approved destination does not match the currently enrolled remote identity."),
        )
    if config.mode == "remote":
        if expected is None:
            raise ValueError(
                "Remote submission requires a fresh destination-bound manifest; recreate and approve it offline.",
            )
        raise ValueError("Approved standalone destination does not match a remote configuration.")
    if config.mode != "standalone":
        raise ValueError("Hub mode configuration cannot dispatch a local submission.")
    current = standalone_destination(config_path, config)
    if expected is not None and expected.identity is not None and expected != current:
        raise ValueError("Approved standalone destination does not match this configuration.")
    return current


def configured_default_worker(config: Config) -> str | None:
    """Return the default this Dispatcher's own configuration names, registered or not."""
    return config.remote.default_worker if config.remote is not None else config.default_worker


def _hub_lookup(
    operation: str, config_path: str | os.PathLike[str] | None, destination: Remote,
    work_call: Callable[[str, dict[str, Any]], dict[str, Any]] | None,
) -> dict[str, Any]:
    if work_call is None:
        from .remote import PinnedWorkCall
        work_call = PinnedWorkCall(config_path, destination)
    return work_call(operation, {})


def registered_workers(config: Config, *, suspended: Set[str]) -> list[_work_protocol.RegisteredWorker]:
    """Reduce this registry to what a Dispatcher needs to choose a Worker, sorted by ID."""
    return [
        {"worker_id": worker_id, "display_name": worker.display_name, "suspended": worker_id in suspended}
        for worker_id, worker in sorted(config.workers.items())
    ]


def list_workers(
    config: Config, config_path: str | os.PathLike[str] | None, destination: Destination | None, *,
    work_call: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
) -> WorkerDirectory:
    """List the Workers registered at the destination and mark the default of this configuration.

    The list helps a user choose. It reserves nothing, and admission still decides.
    """
    if isinstance(destination, Remote):
        document = _hub_lookup("list_workers", config_path, destination, work_call)
        try:
            workers = _work_protocol.decode_worker_directory_reply(document)["workers"]
        except ValueError:
            raise PublicBridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid Worker directory.") from None
    else:
        # Only a Hub can suspend a Worker.
        workers = registered_workers(config, suspended=frozenset())
    default = configured_default_worker(config)
    return {
        "workers": [{**worker, "is_default": worker["worker_id"] == default} for worker in workers],
        "default_worker": default,
        "default_missing": default is not None and all(worker["worker_id"] != default for worker in workers),
    }


def resolve_worker(
    config: Config, config_path: str | os.PathLike[str] | None, destination: Destination | None,
    requested: str | None = None, *,
    work_call: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
) -> WorkerSelection:
    """Choose the Worker for new work: an explicit ID, the configured default, else the only registered one.

    Admission checks that the chosen Worker is registered and not suspended. An approved
    submission already names its Worker and must not be resolved again.
    """
    if requested is not None:
        return {"worker": identifier(requested), "reason": "explicit"}
    is_remote = isinstance(destination, Remote)
    default = configured_default_worker(config)
    if default is not None:
        return {"worker": default, "reason": "remote_default" if is_remote else "standalone_default"}
    if not is_remote:
        return {"worker": config.sole_worker(), "reason": "sole_registered"}
    document = _hub_lookup("resolve_worker", config_path, destination, work_call)
    try:
        worker = _work_protocol.decode_sole_worker_reply(document)
    except ValueError:
        raise PublicBridgeError("REMOTE_HUB_ERROR", "Hub returned an invalid Worker selection.") from None
    return {"worker": worker, "reason": "sole_registered"}


def validate_channel(channel: Channel) -> None:
    if channel not in get_args(Channel):
        raise BridgeRejection("Expected notification channel auto, events, smtp, or none.")


async def submission_worker(
    worker: str | None, *, expected_destination: Destination, destination: Destination | None,
    channel: Channel, resolve_new: Callable[[], WorkerSelection],
) -> str:
    """Return the exact Worker of a submission, choosing one only for raw work that names none.

    A supplied destination marks an approved submission. It must match the adapter and carry its
    Worker, because a new choice could send approved work to someone else.
    """
    if destination is not None and worker is None:
        raise PublicBridgeError(
            "INVALID_SUBMISSION",
            "Pass the approved worker with its destination, unchanged from dry-run; no work was sent.",
        )
    require_supplied_destination(expected_destination, destination)
    validate_channel(channel)
    if worker is not None:
        return worker
    return (await asyncio.to_thread(resolve_new))["worker"]


def require_standalone(config: Config, operation: str) -> None:
    if config.mode == "remote":
        raise BridgeError(
            "REMOTE_DISPATCH_UNAVAILABLE",
            "Remote Hub Dispatcher work operations are unavailable; no local queue was opened.",
        )
    if config.mode == "hub":
        raise BridgeError(
            "HUB_LOCAL_UNAVAILABLE",
            f"{operation} is not a local {config.mode} operation; no standalone queue was opened.",
        )


def cli_expected_destination(
    config: Config, config_path: Path, expected: Destination | None,
) -> Destination | None:
    """Pin CLI selection before reading raw dispatch tasks."""
    if config.mode == "hub":
        raise BridgeError(
            "HUB_LOCAL_UNAVAILABLE",
            "Hub configurations do not open a local Dispatcher queue; use hub start.",
        )
    if config.mode == "remote":
        if expected is None:
            return _current_remote(config, config_path)
        if not isinstance(expected, Remote):
            raise BridgeError(
                "REMOTE_DESTINATION_REQUIRED",
                "Remote submission requires a fresh destination-bound approval; no work was sent.",
            )
    elif isinstance(expected, Remote):
        raise BridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            "Approved destination requires a remote configuration; no work was sent.",
        )
    return expected


def bind_dispatch_target(
    config: Config, config_path: str | os.PathLike[str] | None, expected_destination: Destination | None,
) -> LocalTarget | Remote:
    """Recheck the expected destination and resolve the exact path for a local store."""
    if config.mode == "remote":
        if not isinstance(expected_destination, Remote):
            raise BridgeError(
                "REMOTE_DESTINATION_REQUIRED",
                "A verified remote destination is required; no local queue was opened.",
            )
        if config_path is None:
            raise BridgeError(
                "REMOTE_CONFIG_REQUIRED",
                "Select a remote Dispatcher with its configuration path; no local queue was opened.",
            )
        return _confirm_remote(
            config, config_path, expected_destination,
            PublicBridgeError(
                "REMOTE_DESTINATION_MISMATCH",
                "The enrolled node identity does not match the expected destination; no work was sent.",
            ),
        )
    if isinstance(expected_destination, Remote):
        raise PublicBridgeError(
            "REMOTE_DESTINATION_MISMATCH",
            "A remote destination cannot be used with a non-remote configuration.",
        )
    require_standalone(config, "Dispatcher work")
    if config_path is None:
        raise BridgeError(
            "CONFIG_REQUIRED",
            "Select a standalone Dispatcher with its configuration path; no local queue was opened.",
        )
    resolved_database = resolve_standalone_database(config)
    current_standalone = standalone_destination(
        os.fspath(config_path), config, resolved_database=resolved_database,
    )
    if isinstance(expected_destination, Standalone) and expected_destination != current_standalone:
        raise BridgeError(
            "STANDALONE_DESTINATION_MISMATCH",
            "The selected standalone queue does not match the approved destination; no local queue was opened.",
        )
    return LocalTarget(current_standalone, resolved_database)
