"""Digests for pinned semantic sources.

A pinned semantic source is verified against a ``sha256:`` digest computed
over its bytes after newline normalization, so the same file checked out on
Windows (CRLF) and on Unix (LF) yields the same digest.
"""

from __future__ import annotations

import hashlib
from pathlib import Path


def normalize_newlines(data: bytes) -> bytes:
    """Return ``data`` with CRLF and lone CR line endings replaced by LF.

    ``b"\\r\\n"`` becomes ``b"\\n"`` first, then any remaining ``b"\\r"``
    becomes ``b"\\n"``. All other bytes are kept unchanged.
    """
    return data.replace(b"\r\n", b"\n").replace(b"\r", b"\n")


def digest_bytes(data: bytes) -> str:
    """Return ``"sha256:<lowercase hex>"`` of the newline-normalized ``data``."""
    return "sha256:" + hashlib.sha256(normalize_newlines(data)).hexdigest()


def semantic_source_digest(path: str | Path) -> str:
    """Return the pinning digest of the file at ``path``.

    A relative path resolves against the working directory. ``OSError``
    from reading the file propagates to the caller.
    """
    return digest_bytes(Path(path).read_bytes())
