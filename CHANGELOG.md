# CHANGELOG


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
