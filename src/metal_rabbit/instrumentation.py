import inspect
import time
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import AbstractAsyncContextManager, AsyncExitStack, asynccontextmanager
from functools import lru_cache
from typing import Any, Protocol, runtime_checkable

from metal_rabbit.correlation import bind_from_payload, inject_into_payload, reset_correlation_id

DURATION_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0)


@runtime_checkable
class Instrumentation(Protocol):
    def annotate(self, payload: Any, *, queue: str) -> Any: ...

    def consuming(
        self,
        payload: Any,
        *,
        queue: str,
        task: str,
        headers: Mapping[str, Any] | None = None,
    ) -> AbstractAsyncContextManager[None]: ...


@lru_cache(maxsize=128)
def accepts_headers(consuming: Callable[..., Any]) -> bool:
    parameters = inspect.signature(consuming).parameters
    return "headers" in parameters or any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters.values()
    )


def consuming_context(
    instrumentation: Instrumentation,
    payload: Any,
    *,
    queue: str,
    task: str,
    headers: Mapping[str, Any] | None,
) -> AbstractAsyncContextManager[None]:
    if accepts_headers(type(instrumentation).consuming):
        return instrumentation.consuming(payload, queue=queue, task=task, headers=headers)
    return instrumentation.consuming(payload, queue=queue, task=task)


def inject_publish_headers(
    instrumentation: Instrumentation, headers: dict[str, Any], *, queue: str
) -> None:
    inject = getattr(instrumentation, "inject_headers", None)
    if inject is not None:
        inject(headers, queue=queue)


class NullInstrumentation:
    def annotate(self, payload: Any, *, queue: str) -> Any:
        return payload

    @asynccontextmanager
    async def consuming(
        self,
        payload: Any,
        *,
        queue: str,
        task: str,
        headers: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[None]:
        yield


class CorrelationInstrumentation:
    def annotate(self, payload: Any, *, queue: str) -> Any:
        return inject_into_payload(payload)

    @asynccontextmanager
    async def consuming(
        self,
        payload: Any,
        *,
        queue: str,
        task: str,
        headers: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[None]:
        bind_from_payload(payload)
        try:
            yield
        finally:
            reset_correlation_id()


class MetricsInstrumentation:
    def __init__(self, *, meter: Any = None, meter_name: str = "metal_rabbit.messaging"):
        if meter is None:
            from opentelemetry import metrics

            meter = metrics.get_meter(meter_name)

        self._messages = meter.create_counter(
            name="messaging.consumed.messages",
            unit="{message}",
            description="Messages handled by a consumer, split by outcome",
        )
        self._duration = meter.create_histogram(
            name="messaging.consumed.duration",
            unit="s",
            description="Time a consumer handler took to process a message",
        )

    def annotate(self, payload: Any, *, queue: str) -> Any:
        return payload

    @asynccontextmanager
    async def consuming(
        self,
        payload: Any,
        *,
        queue: str,
        task: str,
        headers: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[None]:
        attributes = {"messaging.destination.name": queue, "task": task}
        started_at = time.perf_counter()
        outcome = "error"
        try:
            yield
            outcome = "ok"
        finally:
            recorded = {**attributes, "outcome": outcome}
            self._messages.add(1, recorded)
            self._duration.record(time.perf_counter() - started_at, recorded)


class CompositeInstrumentation:
    def __init__(self, instrumentations: Iterable[Instrumentation]):
        self._instrumentations = tuple(instrumentations)

    def annotate(self, payload: Any, *, queue: str) -> Any:
        for instrumentation in self._instrumentations:
            payload = instrumentation.annotate(payload, queue=queue)
        return payload

    def inject_headers(self, headers: dict[str, Any], *, queue: str) -> None:
        for instrumentation in self._instrumentations:
            inject_publish_headers(instrumentation, headers, queue=queue)

    @asynccontextmanager
    async def consuming(
        self,
        payload: Any,
        *,
        queue: str,
        task: str,
        headers: Mapping[str, Any] | None = None,
    ) -> AsyncIterator[None]:
        async with AsyncExitStack() as stack:
            for instrumentation in self._instrumentations:
                await stack.enter_async_context(
                    consuming_context(
                        instrumentation,
                        payload,
                        queue=queue,
                        task=task,
                        headers=headers,
                    )
                )
            yield


def compose(*instrumentations: Instrumentation) -> Instrumentation:
    if not instrumentations:
        return NullInstrumentation()
    if len(instrumentations) == 1:
        return instrumentations[0]
    return CompositeInstrumentation(instrumentations)


def duration_view() -> Any:
    from opentelemetry.sdk.metrics.view import ExplicitBucketHistogramAggregation, View

    return View(
        instrument_name="messaging.consumed.duration",
        aggregation=ExplicitBucketHistogramAggregation(boundaries=DURATION_BUCKETS),
    )
