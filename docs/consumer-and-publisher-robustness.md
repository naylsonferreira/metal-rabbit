# Consumer and publisher robustness

How `metal-rabbit` behaves when handlers fail, the broker stops answering or a queue needs a dead-letter queue. Every behavior change sits behind defaults that keep the previous behavior, except where an error is now required: an unroutable message and a publish the broker did not confirm.

## Environment variables (`MetalRabbitSettings`)

| Variable | Default | Effect |
| --- | --- | --- |
| `RABBITMQ_POOL_ACQUIRE_TIMEOUT` | `5` | Seconds to get a channel from the pool. Raises `TimeoutError` when exceeded. |
| `RABBITMQ_PUBLISH_TIMEOUT` | `10` | Seconds for a whole publish (channel, topology, send and confirmation). Raises `PublishTimeout` when exceeded. |
| `RABBITMQ_PING_TIMEOUT` | `5` | Seconds for `ping()`, which now makes a real round trip to the broker. |
| `RABBITMQ_SHUTDOWN_TIMEOUT` | `30` | Seconds `close()` waits, per consumer, for the in-flight message to finish. It also bounds closing the pool and the connection against an unresponsive broker. |
| `RABBITMQ_PREFETCH_COUNT` | `1` | Consumer prefetch; `MetalRabbitConfig.prefetch_count` overrides it. |
| `RABBITMQ_RETRY_MAX_ATTEMPTS` | `5` | Handler attempts per message, counting the first. |
| `RABBITMQ_RETRY_BASE_DELAY` | `0.5` | Seconds before the second attempt; doubles on each attempt. |
| `RABBITMQ_RETRY_MAX_DELAY` | `8` | Cap of the delay between attempts, in seconds. |

`RABBITMQ_BLOCKED_CONNECTION_TIMEOUT` was removed: `aio-pika` never reads it, so the variable never had any effect. Setting it does not break anything (`extra="ignore"`).

### `RABBITMQ_SHUTDOWN_TIMEOUT`

The grace period of a shutdown. When `close()` is called (or a consumer is cancelled), the message inside the handler is not interrupted right away:

- if the handler finishes within the period, the message follows the normal flow (ack, retry or dead letter);
- if the period is exceeded, the handler is cancelled and the message goes back to the queue with `nack(requeue=True)`, so nothing is lost;
- a message is never rejected without requeue because of a shutdown.

Set it above the time of your slowest handler and below the grace period your process manager gives before killing the process.

## `MetalRabbitConfig`

New fields, all optional:

| Field | Default | Effect |
| --- | --- | --- |
| `queue_arguments` | `{}` | `arguments` used when the queue is declared. |
| `dead_letter` | `False` | Enables a dead-letter exchange and queue for the queue. |
| `dead_letter_exchange` | `<exchange>.dlx` | Name of the dead-letter exchange. |
| `dead_letter_queue` | `<queue>.dlq` | Name of the dead-letter queue. |
| `prefetch_count` | `None` | Uses `RABBITMQ_PREFETCH_COUNT`. |
| `ack_mode` | `AckMode.AFTER_HANDLER` | `MANUAL` leaves the ack to the handler. |
| `retry_max_attempts`, `retry_base_delay`, `retry_max_delay` | `None` | Use the environment variables. |

## Consuming

- An exception in the handler does not stop the consumer; the next message is processed.
- The handler is retried with exponential backoff. When the attempts are exhausted:
  - with `dead_letter=True`, the message is published to the dead-letter queue (with confirmation) and only then acked;
  - without a dead-letter queue, it gets `nack(requeue=False)`, as before, but the consumer keeps running.
- If publishing to the dead-letter queue fails, the original message is **not** acked: it goes back with `nack(requeue=True)` after waiting `RABBITMQ_RETRY_MAX_DELAY`.
- A body that is not JSON is never acked and dropped: it goes to the dead-letter queue with `x-failure-reason=invalid_body` or, without one, gets `nack(requeue=False)` and an error log.
- With `ack_mode=MANUAL` the library neither acks nor nacks on success; the handler decides. A failing handler is still retried and forwarded. If the handler already settled the message and then raises, there is no retry.
- Retries happen inside the process while the message is held, so choose `prefetch_count` with that in mind.
- Handlers that are not idempotent should use `retry_max_attempts=1`.

## Dead-letter content and secrets

A message in the dead-letter queue carries the original body, unchanged, and four headers: `x-original-queue`, `x-failure-reason`, `x-attempts` and `x-error-type` (only the exception class name, never its message). The headers of the original message are **not** copied. Redacting secrets inside the body is up to the application: publish a body that is already clean.

## Publishing

- Pool channels open with `publisher_confirms=True` and `on_return_raises=True`.
- An unroutable message raises `UnroutableMessage`; a broker refusal or a missing confirmation raises `PublishNotConfirmed`; exceeding the deadline raises `PublishTimeout` (also a `TimeoutError`). All inherit from `PublishError` (`metal_rabbit.errors`).
- A publish only succeeds after the broker confirms it. If you also write to a database, commit after the publish returns.
- A channel the broker closed because of an error (for example, a missing exchange) is reopened on the next acquisition instead of poisoning the pool.

## Migrating existing durable queues to a dead-letter exchange

Declaring an existing queue again with different `arguments` fails with `PRECONDITION_FAILED` and closes the channel. That is why `dead_letter` is opt-in, and a queue declared without it is still declared without arguments.

To enable the dead-letter queue on a queue that already exists in the broker, pick one of these options before deploying the version that sets `dead_letter=True`:

1. Create a broker policy with `x-dead-letter-exchange` and `x-dead-letter-routing-key` for the queue, and do **not** set `dead_letter=True` until the queue is recreated.
2. Drain and delete the queue during a deploy window; the library recreates it with the dead-letter exchange and queue.
3. Use a new queue name and drain the old one.

The library does not migrate queues by itself, because deleting a queue loses messages.

## Impact on applications using the library

- **Behavior change by default:** a handler is retried up to 5 times and an exception no longer stops the consumer. If you rely on a failure stopping the consumer, or on a non-idempotent handler, adjust `retry_max_attempts`.
- **New publish errors:** code that publishes must handle `PublishError`. Publishing to a missing route is no longer a silent success.
- **Publish deadline:** now exists in the library (`RABBITMQ_PUBLISH_TIMEOUT`). A publish that already started is not cleanly cancelled in the broker, so a timeout may still deliver the message later; callers that repeat the publish need idempotency.
- **Version:** the change is visible to every consumer of the library; adjust the version constraint if you pin `<0.5.0`.

## Quality in the pipeline

- `make coverage-gate`: unit tests only (`-m "not e2e"`); fails under **98%** coverage. The CI test job runs this target, so the pipeline breaks when coverage drops.
- `make duplication`: runs `symilar` and writes `.quality/symilar.txt`. Report only, no gate.
- `make quality`: combines coverage (`coverage.xml`) and duplication into `.quality/quality.txt`.
- On pull requests from the same repository, CI publishes the summary to `GITHUB_STEP_SUMMARY` and comments on the pull request, updating the existing comment (marker `<!-- quality-report -->`) instead of creating a new one on every push. The test job has `permissions: pull-requests: write` for that.
