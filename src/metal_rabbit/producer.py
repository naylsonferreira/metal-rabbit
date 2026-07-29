from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator

from metal_rabbit.client import MetalRabbitClient


class ExchangeType(str, Enum):
    DIRECT = "direct"
    FANOUT = "fanout"
    TOPIC = "topic"
    HEADERS = "headers"


class MetalRabbitConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    exchange_name: str
    queue_name: str
    routing_key: str
    exchange_type: ExchangeType = ExchangeType.DIRECT
    durable: bool = True
    persistent: bool = True

    @field_validator("exchange_name", "queue_name", "routing_key")
    @classmethod
    def must_not_be_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty or blank")
        return value


class MetalRabbitProducer:
    def __init__(self, client: MetalRabbitClient, config: MetalRabbitConfig):
        self.client = client
        self.config = config

    async def setup(self) -> None:
        await self.client.ensure_direct_topology(self.config)

    async def publish(self, message: dict[str, Any] | list[Any] | str | bytes) -> None:
        message = self.client.instrumentation.annotate(message, queue=self.config.queue_name)
        aio_message = self.client.build_message(message, persistent=self.config.persistent)

        async with self.client.channel_session() as channel:
            await self.client.ensure_direct_topology(self.config, channel=channel)
            exchange = await channel.get_exchange(self.config.exchange_name)
            await exchange.publish(
                aio_message,
                routing_key=self.config.routing_key,
                mandatory=True,
            )
