from enum import Enum
from typing import Any

import aio_pika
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
        body, content_type = self.client._serialize_message(message)
        delivery_mode = (
            aio_pika.DeliveryMode.PERSISTENT
            if self.config.persistent
            else aio_pika.DeliveryMode.NOT_PERSISTENT
        )
        aio_message = aio_pika.Message(
            body=body,
            content_type=content_type,
            delivery_mode=delivery_mode,
        )
        async with self.client.channel_session() as channel:
            await self.client.ensure_direct_topology(self.config, channel=channel)
            exchange = await channel.get_exchange(self.config.exchange_name)
            await exchange.publish(
                aio_message,
                routing_key=self.config.routing_key,
                mandatory=True,
            )
