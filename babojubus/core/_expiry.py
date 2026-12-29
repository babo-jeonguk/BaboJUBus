"""Report schema, UTC thresholds and fixed diagnostic codes for credential expiry."""

from __future__ import annotations

import re
from typing import Any


REPORT_VERSION = 1
WARNING_SECONDS = 30 * 86400
CRITICAL_SECONDS = 7 * 86400
SUBJECTS = frozenset({"node", "peer_tls", "hub_tls", "public_tls"})
SEVERITIES = frozenset({"ok", "warning", "unverified", "failed"})
SEVERITY_RANK = {"ok": 0, "warning": 1, "unverified": 2, "failed": 3}
CODES = frozenset({
    "OK", "NODE_DUE", "NODE_LEGACY", "RENEWAL_PENDING", "NODE_AUTH_REQUIRED", "NODE_EXPIRED",
    "GENERATION_CONFLICT", "TLS_EXPIRING", "TLS_UNVERIFIED", "CERT_NOT_CHECKED", "DESTINATION_CHANGED",
    "NODE_REVOKED", "NODE_CREDENTIAL_MISSING", "NODE_STATE_UNVERIFIED", "HUB_UNREACHABLE", "HUB_BUSY",
    "HUB_RESPONSE_INVALID", "HUB_STORAGE_UNVERIFIED",
})
_IDS = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")


def make_check(
    subject: str, code: str, severity: str, days_left: int | None = None, *,
    node_id: str | None = None, generation: int | None = None,
) -> dict[str, Any]:
    if subject not in SUBJECTS:
        raise ValueError("Unknown expiry check subject.")
    if code not in CODES:
        raise ValueError("Unknown expiry diagnostic code.")
    if severity not in SEVERITIES:
        raise ValueError("Unknown expiry severity.")
    if days_left is not None and (isinstance(days_left, bool) or not isinstance(days_left, int) or days_left < 0):
        raise ValueError("Expiry days must be a non-negative integer or null.")
    if subject != "node" and (node_id is not None or generation is not None):
        raise ValueError("Only node checks carry node identity.")
    if node_id is not None and (not isinstance(node_id, str) or not _IDS.fullmatch(node_id)):
        raise ValueError("Invalid node identity.")
    if generation is not None and (
        isinstance(generation, bool) or not isinstance(generation, int) or generation < 1
    ):
        raise ValueError("Invalid node generation.")
    check: dict[str, Any] = {
        "subject": subject,
        "code": code,
        "severity": severity,
        "days_left": days_left,
    }
    if node_id is not None:
        check["node_id"] = node_id
    if generation is not None:
        check["generation"] = generation
    return check


def build_report(
    role: str, checks: list[dict[str, Any]], last_unused_invite_expires_at: int | None = None,
) -> dict[str, Any]:
    if role not in ("hub", "dispatcher"):
        raise ValueError("Unknown expiry report role.")
    if last_unused_invite_expires_at is not None and (
        isinstance(last_unused_invite_expires_at, bool)
        or not isinstance(last_unused_invite_expires_at, int)
        or last_unused_invite_expires_at < 0
    ):
        raise ValueError("Invalid invitation expiry.")
    outcome = "ok"
    for check in checks:
        if SEVERITY_RANK[check["severity"]] > SEVERITY_RANK[outcome]:
            outcome = check["severity"]
    return {
        "version": REPORT_VERSION,
        "role": role,
        "outcome": outcome,
        "checks": checks,
        "last_unused_invite_expires_at": last_unused_invite_expires_at,
    }


def _rounded_days(remaining: int) -> int:
    if remaining <= 0:
        return 0
    return (remaining + 86400 - 1) // 86400


def tls_check(subject: str, expires_at: int | None, now: int) -> dict[str, Any]:
    if expires_at is None:
        return make_check(subject, "CERT_NOT_CHECKED", "unverified")
    remaining = expires_at - now
    days = _rounded_days(remaining)
    if remaining <= CRITICAL_SECONDS:
        return make_check(subject, "TLS_EXPIRING", "failed", days)
    if remaining <= WARNING_SECONDS:
        return make_check(subject, "TLS_EXPIRING", "warning", days)
    return make_check(subject, "OK", "ok", days)


def node_check(
    lease: str, remaining: int | None, *,
    node_id: str | None = None, generation: int | None = None,
) -> dict[str, Any]:
    if lease == "revoked":
        return make_check("node", "NODE_REVOKED", "ok", None, node_id=node_id, generation=generation)
    if lease == "legacy":
        return make_check("node", "NODE_LEGACY", "warning", None, node_id=node_id, generation=generation)
    if lease == "expired" or remaining is None or remaining <= 0:
        return make_check("node", "NODE_EXPIRED", "failed", 0, node_id=node_id, generation=generation)
    days = _rounded_days(remaining)
    if remaining <= CRITICAL_SECONDS:
        return make_check("node", "NODE_DUE", "failed", days, node_id=node_id, generation=generation)
    if lease == "due" or remaining <= WARNING_SECONDS:
        return make_check("node", "NODE_DUE", "warning", days, node_id=node_id, generation=generation)
    return make_check("node", "OK", "ok", days, node_id=node_id, generation=generation)
