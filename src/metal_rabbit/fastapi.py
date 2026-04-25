from fastapi import Request

from metal_rabbit.client import MetalRabbitClient


def get_metal_rabbit_client(request: Request) -> MetalRabbitClient:
    return request.app.state.rabbitmq_client
