"""Report schema, UTC thresholds and fixed diagnostics for credential expiry."""

from __future__ import annotations

import os
import re
import stat
from typing import Any

from cryptography import x509


REPORT_VERSION = 1
WARNING_SECONDS = 30 * 86400
CRITICAL_SECONDS = 7 * 86400
MAX_CERTIFICATE_BYTES = 256 * 1024
SUBJECTS = frozenset({"node", "peer_tls", "hub_tls", "public_tls"})
SEVERITIES = frozenset({"ok", "warning", "unverified", "failed"})
SEVERITY_RANK = {"ok": 0, "warning": 1, "unverified": 2, "failed": 3}
RETRY_CODES = frozenset({"HUB_UNREACHABLE", "HUB_BUSY"})
_IDS = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")

MESSAGES = {
    "OK": "OK.",
    "NODE_DUE": "Node credential is nearing expiry. Bring the private path online and run remote maintain.",
    "NODE_LEGACY": "Automatic expiry is not verified. Upgrade both the Hub and this Dispatcher; then run remote maintain.",
    "RENEWAL_PENDING": "Renewal was interrupted. Keep the credential files; restore the original private path and run remote maintain.",
    "NODE_AUTH_REQUIRED": (
        "Node access was rejected. Check hub nodes with the operator. If active, issue a same-node replacement "
        "with hub rotate NODE_ID --output FILE and use remote connect. If revoked, stop."
    ),
    "NODE_EXPIRED": "The recorded expiry has passed; confirm with the operator.",
    "GENERATION_CONFLICT": (
        "The recorded node generation changed unexpectedly. Stop and verify it with the operator; "
        "revoke the node and tunnel if compromise is suspected."
    ),
    "TLS_EXPIRING": (
        "The checked certificate expires in {days} days. Renew it at its terminator, reload it, "
        "and repeat the verified check."
    ),
    "TLS_UNVERIFIED": (
        "The certificate or hostname could not be verified. Check the original hostname, CA, clock and tunnel. "
        "Do not disable verification."
    ),
    "CERT_NOT_CHECKED": (
        "No verified certificate date is available. Check the configured terminator certificate "
        "before relying on this report."
    ),
    "DESTINATION_CHANGED": "The Hub or node is not the approved destination. Restore the original binding; no work was sent.",
    "NODE_REVOKED": "The node is revoked.",
    "NODE_CREDENTIAL_MISSING": "No local node credential is available. Restore the approved private binding.",
    "NODE_STATE_UNVERIFIED": (
        "Local credential files or their lock could not be verified. "
        "Keep them; check owner, mode and directory, then repeat."
    ),
    "HUB_UNREACHABLE": (
        "The Hub could not be reached over verified HTTPS. Check the private path, tunnel and Hub, then retry."
    ),
    "HUB_BUSY": "The credential lock or Hub is busy. Retry later.",
    "HUB_RESPONSE_INVALID": "The Hub returned an invalid response. Check the Hub and tunnel, then retry.",
    "HUB_STORAGE_UNVERIFIED": (
        "The Hub storage inventory could not be verified. Check the database, key and WAL state without changing them."
    ),
}


class CertificateError(ValueError):
    """A configured public certificate file is malformed or contains private key material."""


def make_check(
    subject: str, code: str, severity: str, days_left: int | None = None, *,
    node_id: str | None = None, generation: int | None = None,
) -> dict[str, Any]:
    if subject not in SUBJECTS:
        raise ValueError("Unknown expiry check subject.")
    if code not in MESSAGES:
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


def exit_code(report: dict[str, Any]) -> int:
    outcome = report["outcome"]
    if outcome == "ok":
        return 0
    if outcome == "failed":
        return 1
    if outcome == "warning":
        return 3
    if any(check["code"] in RETRY_CODES for check in report["checks"]):
        return 5
    return 4


def guidance_lines(report: dict[str, Any]) -> list[str]:
    lines: list[str] = []
    seen: set[str] = set()
    for check in report["checks"]:
        code = check["code"]
        if code == "OK":
            continue
        template = MESSAGES[code]
        if code == "TLS_EXPIRING":
            days = check["days_left"] if check["days_left"] is not None else 0
            template = template.format(days=days)
        if template in seen:
            continue
        seen.add(template)
        lines.append(template)
    return lines


def summary(report: dict[str, Any]) -> dict[str, Any]:
    grouped: dict[str, dict[str, Any]] = {}
    for check in report["checks"]:
        code = check["code"]
        entry = grouped.get(code)
        if entry is None:
            grouped[code] = {
                "code": code,
                "severity": check["severity"],
                "days_left": check["days_left"],
                "count": 1,
            }
            continue
        entry["count"] += 1
        if SEVERITY_RANK[check["severity"]] > SEVERITY_RANK[entry["severity"]]:
            entry["severity"] = check["severity"]
        if check["days_left"] is not None and (
            entry["days_left"] is None or check["days_left"] < entry["days_left"]
        ):
            entry["days_left"] = check["days_left"]
    return {
        "version": REPORT_VERSION,
        "role": report["role"],
        "outcome": report["outcome"],
        "checks": [grouped[code] for code in sorted(grouped)],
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


def der_certificate_expiry(cert_der: bytes | None) -> int | None:
    if not isinstance(cert_der, bytes) or not cert_der or len(cert_der) > MAX_CERTIFICATE_BYTES:
        return None
    try:
        certificate = x509.load_der_x509_certificate(cert_der)
        return int(certificate.not_valid_after_utc.timestamp())
    except Exception:
        return None


def public_certificate_expiry(path: str | os.PathLike[str]) -> int | None:
    """Read one bounded public PEM leaf/chain and return only its leaf expiry date."""
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        descriptor = os.open(path, flags)
    except FileNotFoundError:
        return None
    except OSError:
        return None
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_CERTIFICATE_BYTES:
            raise CertificateError()
        chunks: list[bytes] = []
        total = 0
        while total <= MAX_CERTIFICATE_BYTES:
            chunk = os.read(descriptor, MAX_CERTIFICATE_BYTES + 1 - total)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        data = b"".join(chunks)
    finally:
        os.close(descriptor)
    if len(data) > MAX_CERTIFICATE_BYTES:
        raise CertificateError()
    if not data.strip():
        return None
    if b"PRIVATE KEY" in data:
        raise CertificateError()
    try:
        certificates = x509.load_pem_x509_certificates(data)
    except Exception:
        raise CertificateError() from None
    if not certificates:
        raise CertificateError()
    return int(certificates[0].not_valid_after_utc.timestamp())
