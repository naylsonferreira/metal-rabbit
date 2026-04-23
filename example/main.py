from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from metal_rabbit import (
    BaseConsumer,
    DirectProducer,
    DirectProducerConfig,
    RabbitMQClient,
    RabbitMQSettings,
    get_rabbitmq_client,
)

settings = RabbitMQSettings()

TASK_CONFIG = DirectProducerConfig(
    exchange_name="tasks",
    queue_name="tasks.execute",
    routing_key="tasks.execute",
)


class TaskConsumer(BaseConsumer):
    config = TASK_CONFIG
    _thread_name = "task-consumer"

    def _on_message(self, channel, method, properties, payload: dict) -> None:
        print(f"[TaskConsumer] received: {payload}")
        self.client.ack_message(channel, method.delivery_tag)


@asynccontextmanager
async def lifespan(api: FastAPI):
    client = RabbitMQClient(settings)
    api.state.rabbitmq_client = client
    client.warm_up()

    producer = DirectProducer(client, TASK_CONFIG)
    producer.setup()
    api.state.task_producer = producer

    consumer = TaskConsumer(client)
    api.state.task_consumer = consumer
    consumer.start()

    yield

    consumer.stop()
    client.close()


api = FastAPI(lifespan=lifespan)

api.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@api.get("/healthcheck", status_code=200)
def healthcheck(client: RabbitMQClient = Depends(get_rabbitmq_client)) -> dict[str, str]:
    client.ping()
    return {"message": "OK"}


@api.post("/tasks", status_code=202)
def publish_task(
    body: dict[str, Any],
    client: RabbitMQClient = Depends(get_rabbitmq_client),
) -> dict[str, str]:
    client.publish(queue_name=TASK_CONFIG.queue_name, message=body)
    return {"message": "queued"}
