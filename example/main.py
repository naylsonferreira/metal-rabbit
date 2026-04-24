from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from metal_rabbit.client import MetalRabbitClient, get_metal_rabbit_client
from metal_rabbit.producer import MetalRabbitConfig
from metal_rabbit.settings import MetalRabbitSettings

settings = MetalRabbitSettings()
client = MetalRabbitClient(settings)

TASK_CONFIG = MetalRabbitConfig(
    exchange_name="tasks",
    queue_name="tasks.execute",
    routing_key="tasks.execute",
)


@client.consumer(TASK_CONFIG)
def handle_task(payload: dict) -> None:
    print(f"[task-consumer] received: {payload}")


@asynccontextmanager
async def lifespan(api: FastAPI):
    client.start(api)
    yield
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
def healthcheck(client: MetalRabbitClient = Depends(get_metal_rabbit_client)) -> dict[str, str]:
    client.ping()
    return {"message": "OK"}


@api.post("/tasks", status_code=202)
def publish_task(
    body: dict[str, Any],
    client: MetalRabbitClient = Depends(get_metal_rabbit_client),
) -> dict[str, str]:
    client.publish(queue_name=TASK_CONFIG.queue_name, message=body)
    return {"message": "queued"}
