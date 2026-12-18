# Dependency compatibility

Runtime and optional dependency ranges were widened and tested against a real RabbitMQ broker (lint, 98% unit coverage gate and the end-to-end suite).

## Runtime ranges

| Package | Range | Tested versions |
| --- | --- | --- |
| `aio-pika` | `>=9.6.0,<11.0.0` | 9.6.2, 10.2.7 |
| `loguru` | `>=0.7.0,<0.9.0` | 0.7.3, 0.8.0 |
| `fastapi` (optional extra) | `>=0.115.12,<1.0.0` | 0.115.14, 0.168.1 (with Starlette 1.10.0) |

## OpenTelemetry (optional `[otel]` extra)

`TracingInstrumentation`, `MetricsInstrumentation` and `PoolMetrics` import `opentelemetry` lazily, so the core install does not need it. The `[otel]` extra is `opentelemetry-api` and `opentelemetry-sdk` (`>=1.20.0`). The tests run against the SDK in the dev group; `opentelemetry-instrumentation-aio-pika` is not a dependency.

## Development tooling

- `ruff` is held below 0.16 (`>=0.15,<0.16`). From 0.16 on, the strict lint profile reports new findings on existing code: blind-exception catches that already log the error, `datetime.UTC` alias, quoted annotations, redundant default type arguments and import ordering. Raising the cap requires fixing or deciding on those findings first.
- `pytest` 9 requires `pytest-asyncio` 1.x. With `pytest-asyncio` 1.x the test event loop scope defaults to the function scope, so `asyncio_default_test_loop_scope = "session"` is set to match the session-scoped fixture loop.
- `python-semantic-release` is on 10.x for local use; the release workflow pins its own action version.

## Running the end-to-end suite next to another broker

`RABBITMQ_PORT` selects the AMQP port and `RABBITMQ_MANAGEMENT_PORT` (default `15672`) selects the management API port used by the credential-escaping test, in both Docker Compose and the tests.
