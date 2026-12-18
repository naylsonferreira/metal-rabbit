from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from typing import Any

from metal_rabbit.correlation import NO_CORRELATION_ID, get_correlation_id


def _text_headers(headers: Mapping[str, Any] | None) -> dict[str, str]:
    carrier: dict[str, str] = {}
    for key, value in (headers or {}).items():
        if isinstance(value, bytes):
            carrier[str(key)] = value.decode("utf-8", errors="replace")
        elif isinstance(value, str):
            carrier[str(key)] = value
    return carrier


class TracingInstrumentation:
    def __init__(self, *, tracer: Any = None, tracer_name: str = "metal_rabbit.messaging"):
        if tracer is None:
            from opentelemetry import trace

            tracer = trace.get_tracer(tracer_name)

        self._tracer = tracer

    def annotate(self, payload: Any, *, queue: str) -> Any:
        return payload

    def inject_headers(self, headers: dict[str, Any], *, queue: str) -> None:
        from opentelemetry import propagate

        propagate.inject(headers)

    @asynccontextmanager
    async def consuming(
        self,
        payload: Any,
        *,
        queue: str,
        task: str,
        headers: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[None]:
        from opentelemetry import propagate
        from opentelemetry.trace import SpanKind

        attributes: dict[str, str] = {
            "messaging.system": "rabbitmq",
            "messaging.destination.name": queue,
            "messaging.operation.type": "process",
            "task": task,
        }
        correlation_id = get_correlation_id()
        if correlation_id != NO_CORRELATION_ID:
            attributes["correlation_id"] = correlation_id

        context = propagate.extract(_text_headers(headers))
        with self._tracer.start_as_current_span(
            f"{queue} process",
            context=context,
            kind=SpanKind.CONSUMER,
            attributes=attributes,
        ):
            yield
