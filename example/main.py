from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI
from fastapi.middleware.cors import CORSMiddleware

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.fastapi import get_metal_rabbit_client
from metal_rabbit.producer import MetalRabbitConfig
from metal_rabbit.settings import MetalRabbitSettings

settings = MetalRabbitSettings()
client = MetalRabbitClient(settings=settings)

TASK_CONFIG = MetalRabbitConfig(
    exchange_name="tasks",
    queue_name="tasks.execute",
    routing_key="tasks.execute",
)


@client.consumer(TASK_CONFIG)
async def handle_task(payload: dict) -> None:
    print(f"[task-consumer] received: {payload}")


@asynccontextmanager
async def lifespan(api: FastAPI):
    await client.start(api)
    yield
    await client.close()


api = FastAPI(lifespan=lifespan)

api.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@api.get("/healthcheck", status_code=200)
async def healthcheck(
    rabbit_client: MetalRabbitClient = Depends(get_metal_rabbit_client),
) -> dict[str, str]:
    await rabbit_client.ping()
    return {"message": "OK"}


@api.post("/tasks", status_code=202)
async def publish_task(
    body: dict[str, Any],
    rabbit_client: MetalRabbitClient = Depends(get_metal_rabbit_client),
) -> dict[str, str]:
    await rabbit_client.publish(queue_name=TASK_CONFIG.queue_name, message=body)
    return {"message": "queued"}
