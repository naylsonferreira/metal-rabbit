from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

WAIT_METRIC = "messaging.rabbitmq.channel.pool.wait_time"
WAIT_BUCKETS = (
    0.0005,
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
)


@dataclass(frozen=True)
class PoolSnapshot:
    size: int
    in_use: int

    @property
    def free(self) -> int:
        return max(self.size - self.in_use, 0)


class PoolMetrics:
    def __init__(self, *, meter: Any = None, meter_name: str = "metal_rabbit.pool"):
        if meter is None:
            from opentelemetry import metrics

            meter = metrics.get_meter(meter_name)

        self._snapshot: Callable[[], PoolSnapshot] | None = None
        meter.create_observable_gauge(
            name="messaging.rabbitmq.channel.pool.count",
            callbacks=[self._observe_count],
            unit="{channel}",
            description="Channel pool slots, split by state (used or free)",
        )
        meter.create_observable_gauge(
            name="messaging.rabbitmq.channel.pool.max",
            callbacks=[self._observe_max],
            unit="{channel}",
            description="Maximum number of channels in the pool",
        )
        self._wait = meter.create_histogram(
            name=WAIT_METRIC,
            unit="s",
            description="Time spent waiting to acquire a channel from the pool",
        )

    def attach(self, snapshot: Callable[[], PoolSnapshot]) -> None:
        self._snapshot = snapshot

    def record_wait(self, seconds: float, *, outcome: str) -> None:
        self._wait.record(seconds, {"outcome": outcome})

    def _observe_count(self, options: Any) -> Iterable[Any]:
        from opentelemetry.metrics import Observation

        if self._snapshot is None:
            return []
        snapshot = self._snapshot()
        return [
            Observation(snapshot.in_use, {"state": "used"}),
            Observation(snapshot.free, {"state": "free"}),
        ]

    def _observe_max(self, options: Any) -> Iterable[Any]:
        from opentelemetry.metrics import Observation

        if self._snapshot is None:
            return []
        return [Observation(self._snapshot().size)]


def wait_view() -> Any:
    from opentelemetry.sdk.metrics.view import ExplicitBucketHistogramAggregation, View

    return View(
        instrument_name=WAIT_METRIC,
        aggregation=ExplicitBucketHistogramAggregation(boundaries=WAIT_BUCKETS),
    )
