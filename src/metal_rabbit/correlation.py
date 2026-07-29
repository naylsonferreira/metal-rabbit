import uuid
from contextvars import ContextVar
from typing import Any

CORRELATION_FIELD = "request_id"
CORRELATION_HEADER = "X-Request-ID"
NO_CORRELATION_ID = "-"

_correlation_id: ContextVar[str] = ContextVar(
    "metal_rabbit_correlation_id", default=NO_CORRELATION_ID
)


def new_correlation_id() -> str:
    return uuid.uuid4().hex


def get_correlation_id() -> str:
    return _correlation_id.get()


def set_correlation_id(value: str | None) -> str:
    resolved = value.strip() if isinstance(value, str) else ""
    if not resolved:
        resolved = new_correlation_id()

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

    current = get_correlation_id()
    if current == NO_CORRELATION_ID:
        current = set_correlation_id(None)

    payload.setdefault(CORRELATION_FIELD, current)
    return payload
