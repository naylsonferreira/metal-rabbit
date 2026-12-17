from typing import Any

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.config import AckMode, ExchangeType, MetalRabbitConfig

__all__ = ["AckMode", "ExchangeType", "MetalRabbitConfig", "MetalRabbitProducer"]


class MetalRabbitProducer:
    def __init__(self, client: MetalRabbitClient, config: MetalRabbitConfig):
        self.client = client
        self.config = config

    async def setup(self) -> None:
        await self.client.ensure_direct_topology(self.config)

    async def publish(self, message: dict[str, Any] | list[Any] | str | bytes) -> None:
        message = self.client.instrumentation.annotate(message, queue=self.config.queue_name)
        aio_message = self.client.build_message(message, persistent=self.config.persistent)

        async with self.client.publishing(self.config.queue_name) as channel:
            await self.client.ensure_direct_topology(self.config, channel=channel)
            exchange = await channel.get_exchange(self.config.exchange_name)
            await self.client.confirmed_publish(
                exchange,
                aio_message,
                routing_key=self.config.routing_key,
                destination=self.config.queue_name,
            )
