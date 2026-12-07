"""Opaque page cursors bound to one query context.

A cursor holds the last sort key, a digest of the route, scope and filters, and
the generation the first page came from. It is not a secret and grants nothing: a
decoded key is only ever used inside the caller's own, revalidated query.
"""

import base64
import binascii
import hashlib
import json
from collections.abc import Mapping
from typing import Any

from api.errors import Conflict, InvalidRequest

CURSOR_VERSION = 1
MAX_CURSOR_LENGTH = 2048


def context_digest(route: str, filters: Mapping[str, Any]) -> str:
    material = json.dumps([route, dict(filters)], sort_keys=True, default=str)
    return hashlib.sha256(material.encode()).hexdigest()[:24]


def encode(route: str, filters: Mapping[str, Any], *, after: str, generation: str | None) -> str:
    body = {"v": CURSOR_VERSION, "c": context_digest(route, filters), "g": generation, "a": after}
    return base64.urlsafe_b64encode(json.dumps(body).encode()).decode().rstrip("=")


def decode(cursor: str, route: str, filters: Mapping[str, Any]) -> tuple[str, str | None]:
    """Return ``(after, generation)`` or reject a malformed or foreign cursor."""
    if len(cursor) > MAX_CURSOR_LENGTH:
        raise InvalidRequest("cursor is too long", code="invalid_cursor")
    try:
        raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        body = json.loads(raw)
        version, context, generation, after = (body[k] for k in ("v", "c", "g", "a"))
    except (binascii.Error, ValueError, KeyError, TypeError, RecursionError) as error:
        raise InvalidRequest("cursor is malformed", code="invalid_cursor") from error
    if (version != CURSOR_VERSION or not isinstance(after, str)
            or not (generation is None or isinstance(generation, str))):
        raise InvalidRequest("cursor is malformed", code="invalid_cursor")
    if context != context_digest(route, filters):
        raise InvalidRequest("cursor belongs to a different scope or filter", code="cursor_mismatch")
    return after, generation


def check_generation(expected: str | None, actual: str | None) -> None:
    if expected != actual:
        raise Conflict("the data generation changed; restart pagination without a cursor",
                       code="generation_changed")
