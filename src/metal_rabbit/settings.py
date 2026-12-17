from urllib.parse import quote

from pydantic import SecretStr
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
    RABBITMQ_PASSWORD: SecretStr | None = None
    RABBITMQ_VHOST: str = "/"
    RABBITMQ_HEARTBEAT: int = 600
    RABBITMQ_CHANNEL_POOL_SIZE: int = 10
    RABBITMQ_POOL_ACQUIRE_TIMEOUT: float = 5.0
    RABBITMQ_PUBLISH_TIMEOUT: float = 10.0
    RABBITMQ_PING_TIMEOUT: float = 5.0
    RABBITMQ_SHUTDOWN_TIMEOUT: float = 30.0
    RABBITMQ_PREFETCH_COUNT: int = 1
    RABBITMQ_RETRY_MAX_ATTEMPTS: int = 5
    RABBITMQ_RETRY_BASE_DELAY: float = 0.5
    RABBITMQ_RETRY_MAX_DELAY: float = 8.0

    def get_url(self) -> str | None:
        if (
            self.RABBITMQ_HOST is None
            or self.RABBITMQ_USER is None
            or self.RABBITMQ_PASSWORD is None
        ):
            return None

        vhost = quote(self.RABBITMQ_VHOST.strip().lstrip("/"), safe="")
        user = quote(self.RABBITMQ_USER, safe="")
        password = quote(self.RABBITMQ_PASSWORD.get_secret_value(), safe="")

        return (
            f"amqp://{user}:{password}@"
            f"{self.RABBITMQ_HOST}:{self.RABBITMQ_PORT}/{vhost}"
            f"?heartbeat={self.RABBITMQ_HEARTBEAT}"
        )
