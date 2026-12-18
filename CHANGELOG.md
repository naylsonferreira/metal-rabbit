# CHANGELOG


## v0.6.0 (2026-12-18)

### Features

* feat: propagate trace context through the queue and expose pool metrics (#18)

Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_015WrNKJUJ19BZY2eq1LU82A ([`81cdd11`](https://github.com/naylsonferreira/metal-rabbit/commit/81cdd11f0129a61b0509eeda5007e240458af1bd))


## v0.5.0 (2026-12-17)

### Build System

* build(deps): mover hard-lint-py para dependencias de dev (S8-20)

A lib nao usa hard-lint-py em runtime; manter na imagem final so inchava o runtime da api e do worker. Testes (79) e lint seguem verdes com o grupo dev.

Co-authored-by: OpenBot <335604065+openbotgit[bot]@users.noreply.github.com> ([`da7875a`](https://github.com/naylsonferreira/metal-rabbit/commit/da7875a52e59602d35fab9cb166d89e7b9029362))

### Continuous Integration

* ci: let semantic release push to the protected main with a repository token (#17)

Use a fine-grained RELEASE_TOKEN secret for the release job and skip already uploaded files in the tag-triggered publish job. ([`bc77986`](https://github.com/naylsonferreira/metal-rabbit/commit/bc77986d42ea6c0b1b311c267288e139188f1579))

### Features

* feat: harden consumption, publishing and pool handling (#16)

Keep consumers alive on handler errors, requeue in-flight messages on close, add opt-in dead-letter queues with configurable retry, publish confirmation and deadlines, configurable prefetch and ack mode, escaped connection URL credentials, a 98% coverage gate, a duplication report and a quality comment on pull requests. Dependencies updated. ([`b532bb8`](https://github.com/naylsonferreira/metal-rabbit/commit/b532bb8ea8c2a055177aac69afab558a7f5034b4))

### Unknown

* Merge pull request #15 from naylsonferreira/task/s8-20-lint-fora-do-runtime

build(deps): mover hard-lint-py para dependencias de dev (S8-20) ([`c9a6e1f`](https://github.com/naylsonferreira/metal-rabbit/commit/c9a6e1f2ad45a7c7c8001e3181f0e073608590e8))


## v0.4.0 (2026-07-31)

### Features

* feat: make instrumentation optional and own the correlation id (#12)

* feat(correlation): carry one id from an http request through the queue

A request that crosses a service boundary through RabbitMQ loses its identity:
the log lines on the other side have no way back to the caller. This adds the id
that ties them together -- a contextvar, the payload field that carries it over
the wire, and the two operations that matter: binding it from a consumed payload
and injecting it into a published one.

`get_correlation_id()` returns "-" rather than None when there is nothing in
context, so a log format that prints the field keeps its shape.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* feat(instrumentation): make instrumentation an opt-in protocol

Two methods and no base class to inherit: `annotate` for outgoing payloads and
`consuming` as an async context manager around a handler. Those are the only two
points worth wrapping, and a context manager covers what a consumer needs -- bind
before, learn the outcome, time it, clean up after.

Four implementations ship with it. `NullInstrumentation` is the default and does
nothing. `CorrelationInstrumentation` injects and binds the correlation id.
`MetricsInstrumentation` counts messages by outcome and times the handler, and
sits behind the new `[otel]` extra so the library keeps no OpenTelemetry
dependency of its own. `compose(...)` runs several in order and collapses to the
null case when given nothing.

`duration_view()` ships the histogram boundaries the duration instrument expects.
OTel's defaults start at 0, 5, 10, 25 -- sized for milliseconds, while the
instrument reports seconds as the convention asks. A handler taking single-digit
milliseconds therefore lands entirely in the first bucket and the quantile
interpolates inside it: measured before writing this, a p95 over 2.6 ms of work
read 4.75 s.

The meter is injectable, so a test or an app that keeps its own provider does not
have to touch the global one.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* feat(client): apply the instrumentation and stamp every message

The client takes an `instrumentation` argument and applies it in two places: on
the payload it is about to publish, and around the callback that handles a
consumed message. The consume wrapper sits in `consume`, the single point every
consumer goes through, so both the decorator API and `MetalRabbitConsumer` get it.

Message building moved into `client.build_message`, which the producer now reuses
instead of assembling its own `aio_pika.Message`. That duplication was the reason
an application wanting one extra property had to copy the whole publish body.

Every message now carries an AMQP `timestamp`. Nothing in the library reads it --
RabbitMQ does: `queue_head_message_timestamp`, the age of the oldest message still
waiting, is `NaN` unless the publisher set the property, and without it a
dashboard cannot tell a queue that is merely busy from one that stopped being
drained.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* feat(fastapi): add the correlation id middleware

Honours an incoming `X-Request-ID`, mints one when it is absent or blank, and
echoes it back on the response so a caller can quote the id it was given. Lives
in the fastapi module, so it costs nothing to anyone not using the extra.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* docs: document the instrumentation, the correlation id and the duration view

Imports are per module, since the project keeps `__init__.py` empty.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* chore(deps): move the lock to hard-lint-py 0.4.1

0.4.0's `install` wrote `[tool.ruff]`, `[tool.black]` and `[tool.isort]` into the
project's pyproject.toml, and its own `lint` then refused a project that has
those sections -- so running the setup the Makefile asks for left `make lint`
broken. 0.4.1 drops that write ("installer não escreve no projeto do usuário"),
and also fixes the `target-version` and the `[tool.ruff.lint]` placement it used
to emit.

The constraint already allowed it; only the lock was behind, and this repository
was the only one of the three still pinned to 0.4.0. `make lint` and `make
format` are clean on 0.4.1 with no source changes.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* fix(correlation): validate the incoming id and copy the payload

The id arrives from outside — an HTTP header, or the payload of a message
someone else published — and ends up on every log line, so only
[A-Za-z0-9._-]{1,64} is adopted; anything else is replaced by a fresh id.
Validating inside set_correlation_id covers both doors, including
bind_from_payload, which had no transport-level protection at all.

inject_into_payload now returns a copy instead of writing into the caller's
dict, where setdefault made a reused payload publish the id of the first
context it passed through.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

* refactor(instrumentation): type consuming as an async context manager

The protocol declared consuming as returning Any, so nothing stopped an
implementation from returning something that is not a context manager —
including the runtime_checkable isinstance, which only checks that the
methods exist. Typing it as AbstractAsyncContextManager[None] makes mypy
reject that and documents the contract for anyone writing their own.

Co-Authored-By: Claude Opus 5 <noreply@anthropic.com>

---------

Co-authored-by: Claude Opus 5 <noreply@anthropic.com> ([`b0d8278`](https://github.com/naylsonferreira/metal-rabbit/commit/b0d8278ac1d65dfe9bc8c8a479a25805fcb46b82))


## v0.3.1 (2026-04-25)

### Fixes

* fix: regenerate poetry.lock and fix cross-platform CI

poetry.lock was out of sync after adding fastapi to dev deps and optional extras.
Replaces snok/install-poetry with pipx install poetry in multiplatform workflow
to fix PATH setup on Windows. Excludes e2e tests (require RabbitMQ) from the
cross-platform matrix job.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`65645cf`](https://github.com/naylsonferreira/metal-rabbit/commit/65645cf43b5be47c449ad8645f321cf7e3fb285b))


## v0.3.0 (2026-04-25)

### Documentation

* docs: update imports to metal_rabbit.fastapi across README and example

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`86cab1f`](https://github.com/naylsonferreira/metal-rabbit/commit/86cab1fcfcc9b7eb63ac2df44cec1c51dfada682))

### Features

* feat: use SecretStr for RABBITMQ_PASSWORD to prevent credential leaks in logs

Password is now stored as pydantic.SecretStr — str(settings) and repr(settings)
show '**********' instead of the plaintext value. get_url() calls
get_secret_value() internally so the AMQP URL is still constructed correctly.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`216ec65`](https://github.com/naylsonferreira/metal-rabbit/commit/216ec65de598b2022d5d10d908caf77afb5e27d9))

### Fixes

* fix: enforce config class attribute and use public API in e2e fixture

MetalRabbitConsumer.__init__ now raises TypeError immediately if a subclass
forgets to define the required config attribute, instead of failing later at
start(). e2e fixture uses client.start() instead of the internal _ensure_started().

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`29c289c`](https://github.com/naylsonferreira/metal-rabbit/commit/29c289c09bf48c995f1d44733d42c67022d8bcf1))

### Refactoring

* refactor: extract FastAPI dependency to optional metal_rabbit.fastapi module

Moves get_metal_rabbit_client and its fastapi import out of client.py into a
new metal_rabbit.fastapi module. fastapi is now an optional dependency installed
via pip install metal-rabbit[fastapi], keeping the core library framework-agnostic.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`dba5038`](https://github.com/naylsonferreira/metal-rabbit/commit/dba50384dd5186bfb9b88aea15b559945911455f))


## v0.2.0 (2026-04-25)

### Documentation

* docs: update README to reflect async API and Pydantic model

Fixes all sync call examples to use await, corrects config table entry from
RABBITMQ_POOL_SIZE to RABBITMQ_CHANNEL_POOL_SIZE, describes MetalRabbitConfig
as Pydantic model with validation, and updates consumer signature to aio_pika.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`9af516e`](https://github.com/naylsonferreira/metal-rabbit/commit/9af516ed2ba8a08e481c41ee9cf1fb9439ff6661))

### Features

* feat: convert MetalRabbitConfig to Pydantic BaseModel with field validation

Replaces frozen dataclass with Pydantic BaseModel (ConfigDict frozen=True).
Adds field_validator rejecting empty or blank exchange_name, queue_name, and routing_key.
Adds pydantic as an explicit project dependency.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`2585c27`](https://github.com/naylsonferreira/metal-rabbit/commit/2585c2710e6e8947f43cf17c39c03b2628367490))

### Fixes

* fix: replace single-letter variable c with rabbit_client in route handlers

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`8ccaeef`](https://github.com/naylsonferreira/metal-rabbit/commit/8ccaeefecba154441380a8cfd0497beb2e470b59))

### Refactoring

* refactor: use semantic names throughout codebase

- Rename thread_name → task_name in consumer decorator (no more threads)
- Rename fn → handler, _handler → _dispatch in _run_consumer
- Mark unused message param as _message in _dispatch
- Destructure consumer_registry tuples instead of using args[2]
- Rename ch → topology_channel, exch → exchange_obj
- Remove DirectProducerConfig and DirectProducer aliases from producer
- Update tests to use MetalRabbitConfig and MetalRabbitProducer directly
- Replace single-letter variable c → rabbit_client in tests

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`e360c88`](https://github.com/naylsonferreira/metal-rabbit/commit/e360c88304460ddedb2ddb6a3af563612dcc0cea))

### Testing

* test: add Pydantic validation and non-JSON message handling tests

Adds parametrized tests for empty and blank field rejection in MetalRabbitConfig.
Adds test for string exchange_type coercion to ExchangeType enum.
Adds test verifying non-JSON messages are logged and discarded without stopping the consumer.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`b377d96`](https://github.com/naylsonferreira/metal-rabbit/commit/b377d969071af5e588ffcaf81775729bf3dee579))


## v0.1.0 (2026-04-25)

### Chores

* chore: update example, docker-compose, Makefile and drop LICENSE file

- example: migrate from class-based consumer to decorator API
- docker-compose: read credentials from .env, add named volume
- Makefile: add run-example target
- __init__.py: keep empty (lint requirement)
- LICENSE: removed (license declared inline in pyproject.toml)

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`0b3ccae`](https://github.com/naylsonferreira/metal-rabbit/commit/0b3ccae167d84e02737590f461b48a65abaf3738))

### Documentation

* docs: write README with full API reference for PyPI publication

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`9a44f1b`](https://github.com/naylsonferreira/metal-rabbit/commit/9a44f1b58f0bb4dd87ef0561dae1618ce52a303c))

### Features

* feat: migrate from pika (sync) to aio-pika (async)

Replaces the blocking pika connection pool with a single aio-pika
connect_robust connection and a lightweight async channel pool.
All public methods (publish, consume, ensure_direct_topology,
ping, warm_up, start, close) are now async coroutines. Consumers
run as asyncio Tasks instead of daemon threads.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`b14dba5`](https://github.com/naylsonferreira/metal-rabbit/commit/b14dba52c6b2f9647f87e91dcb0282704254f2a0))

* feat: rename client class and add decorator consumer API with lifecycle

Renames RabbitMQClient to MetalRabbitClient and get_rabbitmq_client to
get_metal_rabbit_client. Adds @client.consumer() decorator, client.start()
to spawn consumer threads, and graceful shutdown in close().

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`7d613f2`](https://github.com/naylsonferreira/metal-rabbit/commit/7d613f2b3293320ce780ca9885b81488830f312a))

* feat: add ExchangeType enum and rename config/producer classes

Replaces Literal string type with ExchangeType enum on MetalRabbitConfig.
Keeps DirectProducerConfig and DirectProducer as backwards-compat aliases.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`de03c1c`](https://github.com/naylsonferreira/metal-rabbit/commit/de03c1ce8ea5e1048d8d35f9e77b395d5b5f22be))

* feat: add e2e tests with RabbitMQ docker-compose and CI job

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`5e40e6b`](https://github.com/naylsonferreira/metal-rabbit/commit/5e40e6b6f6c3e795547854b061f421a7095d9474))

### Refactoring

* refactor: update example to async API

Route handlers and lifespan now use await for async client methods.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`a8b7059`](https://github.com/naylsonferreira/metal-rabbit/commit/a8b705908264eff8b66badb447dc4af27455d970))

* refactor: rename RabbitMQSettings and BaseConsumer to MetalRabbit prefix

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`b9677b6`](https://github.com/naylsonferreira/metal-rabbit/commit/b9677b6eb23bcac90550b38ed30f8d6e5d1bc2cd))

### Testing

* test: rewrite tests for async API with AsyncMock stubs

Unit tests now use AsyncMock/MagicMock instead of StubChannel/StubConnection.
E2e tests are async with function-scoped fixture to avoid cross-loop errors.
Settings tests isolated from .env via _env_file=None and monkeypatch.

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`5f40ce3`](https://github.com/naylsonferreira/metal-rabbit/commit/5f40ce3f8dd14151b301d56b026ec5cd999c3ac1))

* test: update tests for MetalRabbit renamed API

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`639156e`](https://github.com/naylsonferreira/metal-rabbit/commit/639156e43b7f27a2588665386bc5e9c365de780c))


## v0.0.0 (2026-04-23)

### Chores

* chore: setup project structure, lint config and CI pipelines

Co-Authored-By: Claude Sonnet 4.6 <noreply@anthropic.com> ([`3b488a5`](https://github.com/naylsonferreira/metal-rabbit/commit/3b488a51ec4a8a29fe7b829a025123a16603b4c1))

### Unknown

* Initial commit ([`310d9f4`](https://github.com/naylsonferreira/metal-rabbit/commit/310d9f4938b6073245791f944ed1e9e2fd80ba28))
