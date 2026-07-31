from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.correlation import (
    CORRELATION_HEADER,
    reset_correlation_id,
    set_correlation_id,
)


def get_metal_rabbit_client(request: Request) -> MetalRabbitClient:
    return request.app.state.rabbitmq_client


class CorrelationIdMiddleware(BaseHTTPMiddleware):
    header = CORRELATION_HEADER

    async def dispatch(self, request: Request, call_next) -> Response:
        correlation_id = set_correlation_id(request.headers.get(self.header))
        try:
            response = await call_next(request)
        finally:
            reset_correlation_id()

        response.headers[self.header] = correlation_id
        return response
