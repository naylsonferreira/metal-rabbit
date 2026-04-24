import pika
from pydantic_settings import BaseSettings, SettingsConfigDict


class MetalRabbitSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    RABBITMQ_HOST: str | None = None
    RABBITMQ_PORT: int = 5672
    RABBITMQ_USER: str | None = None
    RABBITMQ_PASSWORD: str | None = None
    RABBITMQ_VHOST: str = "/"
    RABBITMQ_HEARTBEAT: int = 600
    RABBITMQ_BLOCKED_CONNECTION_TIMEOUT: int = 300
    RABBITMQ_POOL_SIZE: int = 10
    RABBITMQ_POOL_ACQUIRE_TIMEOUT: int = 5

    def get_url(self) -> str | None:
        if not all([self.RABBITMQ_HOST, self.RABBITMQ_USER, self.RABBITMQ_PASSWORD]):
            return None

        vhost = self.RABBITMQ_VHOST.strip() or "/"
        if not vhost.startswith("/"):
            vhost = f"/{vhost}"

        return (
            f"amqp://{self.RABBITMQ_USER}:{self.RABBITMQ_PASSWORD}@"
            f"{self.RABBITMQ_HOST}:{self.RABBITMQ_PORT}{vhost}"
        )

    def get_parameters(self) -> pika.URLParameters | None:
        url = self.get_url()
        if url is None:
            return None

        params = pika.URLParameters(url)
        params.heartbeat = self.RABBITMQ_HEARTBEAT
        params.blocked_connection_timeout = self.RABBITMQ_BLOCKED_CONNECTION_TIMEOUT
        return params
