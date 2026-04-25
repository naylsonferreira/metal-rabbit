import asyncio
from abc import ABC, abstractmethod

import aio_pika

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.producer import MetalRabbitConfig


class MetalRabbitConsumer(ABC):
    config: MetalRabbitConfig
    _task_name: str = "consumer"

    def __init__(self, client: MetalRabbitClient):
        self.client = client
        self._task: asyncio.Task | None = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> None:
        if self.is_running:
            return
        await self.client.ensure_direct_topology(self.config)
        self._task = asyncio.create_task(
            self.client.consume(
                config=self.config,
                on_message_callback=self._on_message,
                name=self._task_name,
            ),
            name=self._task_name,
        )

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    @abstractmethod
    async def _on_message(self, message: aio_pika.IncomingMessage, payload: dict) -> None: ...
