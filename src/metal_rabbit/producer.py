from dataclasses import dataclass
from enum import Enum
from typing import Any

import pika

from metal_rabbit.client import MetalRabbitClient


class ExchangeType(str, Enum):
    DIRECT = "direct"
    FANOUT = "fanout"
    TOPIC = "topic"
    HEADERS = "headers"


@dataclass(frozen=True)
class MetalRabbitConfig:
    exchange_name: str
    queue_name: str
    routing_key: str
    exchange_type: ExchangeType = ExchangeType.DIRECT
    durable: bool = True
    persistent: bool = True


DirectProducerConfig = MetalRabbitConfig


class MetalRabbitProducer:
    def __init__(self, client: MetalRabbitClient, config: MetalRabbitConfig):
        self.client = client
        self.config = config

    def setup(self) -> None:
        self.client.ensure_direct_topology(self.config)

    def publish(self, message: dict[str, Any] | list[Any] | str | bytes) -> None:
        body, content_type = self.client._serialize_message(message)
        properties = pika.BasicProperties(
            content_type=content_type,
            delivery_mode=2 if self.config.persistent else 1,
        )

        with self.client.channel_session(confirm_delivery=True) as channel:
            self.client.ensure_direct_topology(self.config, channel=channel)
            channel.basic_publish(
                exchange=self.config.exchange_name,
                routing_key=self.config.routing_key,
                body=body,
                properties=properties,
                mandatory=True,
            )


DirectProducer = MetalRabbitProducer
