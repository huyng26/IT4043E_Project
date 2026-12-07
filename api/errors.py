"""Errors that routes translate to sanitized HTTP responses."""


class ApiError(Exception):
    """An expected failure with a public code and message (never internal detail)."""

    status = 400
    code = "invalid_request"

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code


class InvalidRequest(ApiError):
    """400: well-typed parameters that do not make sense together."""


class NotFound(ApiError):
    status, code = 404, "not_found"


class Conflict(ApiError):
    """409: incompatible comparison, rule version or generation context."""

    status, code = 409, "conflict"


class Unavailable(ApiError):
    """503: a required dependency is missing or failing."""

    status, code = 503, "unavailable"
