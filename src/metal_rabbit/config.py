from enum import Enum
from typing import Any

from pydantic import BaseModel, ConfigDict, field_validator


class ExchangeType(str, Enum):
    DIRECT = "direct"
    FANOUT = "fanout"
    TOPIC = "topic"
    HEADERS = "headers"


class AckMode(str, Enum):
    AFTER_HANDLER = "after_handler"
    MANUAL = "manual"


class MetalRabbitConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    exchange_name: str
    queue_name: str
    routing_key: str
    exchange_type: ExchangeType = ExchangeType.DIRECT
    durable: bool = True
    persistent: bool = True
    queue_arguments: dict[str, Any] = {}
    dead_letter: bool = False
    dead_letter_exchange: str | None = None
    dead_letter_queue: str | None = None
    prefetch_count: int | None = None
    ack_mode: AckMode = AckMode.AFTER_HANDLER
    retry_max_attempts: int | None = None
    retry_base_delay: float | None = None
    retry_max_delay: float | None = None

    @property
    def resolved_dead_letter_exchange(self) -> str:
        return self.dead_letter_exchange or f"{self.exchange_name}.dlx"

    @property
    def resolved_dead_letter_queue(self) -> str:
        return self.dead_letter_queue or f"{self.queue_name}.dlq"

    @property
    def declared_queue_arguments(self) -> dict[str, Any]:
        arguments = dict(self.queue_arguments)
        if self.dead_letter:
            arguments["x-dead-letter-exchange"] = self.resolved_dead_letter_exchange
            arguments["x-dead-letter-routing-key"] = self.resolved_dead_letter_queue
        return arguments

    @field_validator("exchange_name", "queue_name", "routing_key")
    @classmethod
    def must_not_be_empty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be empty or blank")
        return value
