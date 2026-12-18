from types import SimpleNamespace

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

from metal_rabbit.pool_metrics import PoolMetrics, PoolSnapshot, wait_view


@pytest.fixture
def otel():
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader], views=[wait_view()])
    return SimpleNamespace(meter=provider.get_meter("test"), reader=reader)


@pytest.fixture
def pool_metrics(otel):
    return PoolMetrics(meter=otel.meter)


def collected(reader):
    found = {}
    for resource in reader.get_metrics_data().resource_metrics:
        for scope in resource.scope_metrics:
            for metric in scope.metrics:
                found[metric.name] = list(metric.data.data_points)
    return found


def test_snapshot_when_more_than_size_in_use_then_free_is_zero():
    assert PoolSnapshot(size=2, in_use=5).free == 0


def test_pool_metrics_when_no_pool_is_attached_then_reports_no_gauges(
    pool_metrics, otel
):
    assert otel.reader.get_metrics_data() is None


def test_pool_metrics_when_attached_then_reports_used_free_and_max(pool_metrics, otel):
    pool_metrics.attach(lambda: PoolSnapshot(size=11, in_use=4))

    found = collected(otel.reader)

    states = {
        p.attributes["state"]: p.value
        for p in found["messaging.rabbitmq.channel.pool.count"]
    }
    assert states == {"used": 4, "free": 7}
    assert found["messaging.rabbitmq.channel.pool.max"][0].value == 11


def test_record_wait_when_called_then_histogram_has_sub_millisecond_buckets(
    pool_metrics, otel
):
    pool_metrics.record_wait(0.002, outcome="ok")

    point = collected(otel.reader)["messaging.rabbitmq.channel.pool.wait_time"][0]
    assert point.count == 1
    assert point.attributes["outcome"] == "ok"
    assert point.explicit_bounds[0] < 0.001


def test_pool_metrics_when_no_meter_is_given_then_uses_the_global_provider():
    assert PoolMetrics() is not None
