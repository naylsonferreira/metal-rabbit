import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.config import MetalRabbitConfig


class Recorder:
    def __init__(
        self,
        *,
        fail_first: int = 0,
        error: Exception | None = None,
        release: asyncio.Event | None = None,
        ack: bool = False,
    ):
        self.calls: list[Any] = []
        self.started = asyncio.Event()
        self.finished = asyncio.Event()
        self._fail_first = fail_first
        self._error = error or RuntimeError("boom")
        self._release = release
        self._ack = ack

    async def __call__(self, message: Any, payload: Any) -> None:
        self.calls.append(payload)
        self.started.set()
        if self._release is not None:
            await self._release.wait()
        if len(self.calls) <= self._fail_first:
            raise self._error
        if self._ack:
            await message.ack()
        self.finished.set()


class ConsumerRunner:
    def __init__(self) -> None:
        self.tasks: list[asyncio.Task[None]] = []

    def start(
        self,
        client: MetalRabbitClient,
        config: MetalRabbitConfig,
        handler: Callable[[Any, Any], Awaitable[None]],
    ) -> asyncio.Task[None]:
        task = asyncio.create_task(
            client.consume(config=config, on_message_callback=handler)
        )
        self.tasks.append(task)
        return task

    async def stop_all(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


class StallProxy:
    def __init__(self, target_host: str, target_port: int) -> None:
        self._target = (target_host, target_port)
        self._server: asyncio.Server | None = None
        self._frozen = asyncio.Event()
        self._frozen.set()
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def port(self) -> int:
        assert self._server is not None
        return self._server.sockets[0].getsockname()[1]

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._on_connect, "127.0.0.1", 0)

    def freeze(self) -> None:
        self._frozen.clear()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _on_connect(
        self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter
    ) -> None:
        upstream_reader, upstream_writer = await asyncio.open_connection(*self._target)
        for source, sink in (
            (client_reader, upstream_writer),
            (upstream_reader, client_writer),
        ):
            task = asyncio.create_task(self._pipe(source, sink))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _pipe(
        self, source: asyncio.StreamReader, sink: asyncio.StreamWriter
    ) -> None:
        try:
            while data := await source.read(65536):
                await self._frozen.wait()
                sink.write(data)
                await sink.drain()
        finally:
            sink.close()


async def wait_until(
    condition: Callable[[], Awaitable[bool] | bool], timeout: float = 10.0
) -> None:
    async with asyncio.timeout(timeout):
        while True:
            result = condition()
            if asyncio.iscoroutine(result):
                result = await result
            if result:
                return
            await asyncio.sleep(0.05)


async def ready_count(client: MetalRabbitClient, queue_name: str) -> int:
    assert client._connection is not None
    channel = await client._connection.channel()
    try:
        queue = await channel.declare_queue(queue_name, durable=True, passive=True)
        return queue.declaration_result.message_count or 0
    finally:
        await channel.close()


async def fetch_one(client: MetalRabbitClient, queue_name: str, timeout: float = 5.0) -> Any:
    async with asyncio.timeout(timeout):
        while True:
            async with client.channel_session() as channel:
                queue = await channel.declare_queue(queue_name, durable=True, passive=True)
                incoming = await queue.get(fail=False)
            if incoming is not None:
                return incoming
            await asyncio.sleep(0.05)


async def wait_for_ready(
    client: MetalRabbitClient, queue_name: str, expected: int
) -> None:
    async with asyncio.timeout(10.0):
        while await ready_count(client, queue_name) != expected:
            await asyncio.sleep(0.05)
