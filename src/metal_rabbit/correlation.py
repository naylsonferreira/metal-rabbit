import re
import uuid
from contextvars import ContextVar
from typing import Any

CORRELATION_FIELD = "request_id"
CORRELATION_HEADER = "X-Request-ID"
NO_CORRELATION_ID = "-"
MAX_CORRELATION_ID_LENGTH = 64

_VALID_CORRELATION_ID = re.compile(rf"\A[A-Za-z0-9._-]{{1,{MAX_CORRELATION_ID_LENGTH}}}\Z")

_correlation_id: ContextVar[str] = ContextVar(
    "metal_rabbit_correlation_id", default=NO_CORRELATION_ID
)


def new_correlation_id() -> str:
    return uuid.uuid4().hex


def get_correlation_id() -> str:
    return _correlation_id.get()


def is_valid_correlation_id(value: Any) -> bool:
    return isinstance(value, str) and _VALID_CORRELATION_ID.match(value) is not None


def set_correlation_id(value: str | None) -> str:
    candidate = value.strip() if isinstance(value, str) else ""
    resolved = candidate if is_valid_correlation_id(candidate) else new_correlation_id()

    _correlation_id.set(resolved)
    return resolved


def reset_correlation_id() -> None:
    _correlation_id.set(NO_CORRELATION_ID)


def bind_from_payload(payload: Any) -> str:
    if isinstance(payload, dict):
        return set_correlation_id(payload.get(CORRELATION_FIELD))
    return set_correlation_id(None)


def inject_into_payload(payload: Any) -> Any:
    if not isinstance(payload, dict):
        return payload

    if CORRELATION_FIELD in payload:
        return payload

    current = get_correlation_id()
    if current == NO_CORRELATION_ID:
        current = set_correlation_id(None)

    return {**payload, CORRELATION_FIELD: current}
