"""Bounded readers for the leaf expiry date of a public certificate."""

from __future__ import annotations

import os
import stat

from cryptography import x509


_MAX_CERTIFICATE_BYTES = 256 * 1024


class CertificateError(ValueError):
    """A configured public certificate file is malformed or contains private key material."""


def der_certificate_expiry(cert_der: bytes | None) -> int | None:
    if not isinstance(cert_der, bytes) or not cert_der or len(cert_der) > _MAX_CERTIFICATE_BYTES:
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
        if not stat.S_ISREG(info.st_mode) or info.st_size > _MAX_CERTIFICATE_BYTES:
            raise CertificateError()
        chunks: list[bytes] = []
        total = 0
        while total <= _MAX_CERTIFICATE_BYTES:
            chunk = os.read(descriptor, _MAX_CERTIFICATE_BYTES + 1 - total)
            if not chunk:
                break
            chunks.append(chunk)
            total += len(chunk)
        data = b"".join(chunks)
    finally:
        os.close(descriptor)
    if len(data) > _MAX_CERTIFICATE_BYTES:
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
