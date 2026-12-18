# Tracing across the queue and channel pool metrics

## The gap this closes

The publisher side already carries trace context when `opentelemetry-instrumentation-aio-pika` is installed: it wraps `Exchange.publish` and injects `traceparent` into the message headers. The consumer side is not enough. Measured against a real RabbitMQ (aio-pika 9.6.2 and 10.2.7, instrumentation 0.67b2) with `queue.iterator()`, which is how this library consumes:

- a `receive` consumer span is created and is a child of the producer span (same `trace_id`), but it ends before the handler runs, because the instrumentation wraps the callback that feeds the iterator;
- inside the handler `trace.get_current_span()` is invalid, so spans created by the handler (httpx, database) start new, unrelated traces.

The link to the publisher exists; the work done by the consumer is not under it.

## What the library does

- Publishing: `client.publish` and `MetalRabbitProducer.publish` call `inject_headers` on the instrumentation, and `TracingInstrumentation` injects the current context (`traceparent`, `tracestate`) into `message.headers`.
- Consuming: the client passes `message.headers` to `consuming(..., headers=...)`. `TracingInstrumentation` extracts the context and runs the handler inside a `CONSUMER` span named `<queue> process`, current for the whole handler. Each retry attempt opens its own span.
- With the official instrumentation also installed, its producer span overwrites the injected `traceparent`, so the consumer span becomes a child of the producer span. The official `receive` span stays a sibling and is harmless. Without it the consumer span is a child of whatever span was active at publish time.
- The correlation id still travels in the payload (`request_id`) and is added to the span as `correlation_id` when `CorrelationInstrumentation` runs before `TracingInstrumentation` in `compose(...)`.

## Compatibility and impact

- `Instrumentation.consuming` gained an optional `headers` keyword. The client only passes it to implementations whose signature accepts `headers` or `**kwargs`, so existing `consuming(self, payload, *, queue, task)` implementations keep working. `inject_headers` is an optional method found with `getattr`.
- `MetalRabbitClient(pool_metrics=...)` and `build_message(headers=...)` are new optional parameters; `instrumented_message` is new.
- This is a `feat`, so semantic-release bumps the minor version (0.5.0 to 0.6.0). Projects pinned `<0.6.0` (API and worker today) must raise the cap to adopt it; nothing breaks for those that stay on 0.5.x.
- NEKO is on 0.4.0 and is unaffected until it bumps; upgrading it skips 0.5.0 (robustness changes, see `consumer-and-publisher-robustness.md`) and 0.6.0 together.

## Channel pool metrics

`PoolMetrics` is passed to the client and observes the channel pool: slots in use and free, the pool maximum, and the time spent waiting to acquire a channel, including acquisitions that timed out (`outcome="timeout"`). `wait_view()` gives the histogram sub-millisecond boundaries, like `duration_view()` does for the consumer duration. "Free" is the pool maximum minus the channels held, not the number of idle channels already opened.
