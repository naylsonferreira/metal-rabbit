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
    RABBITMQ_BLOCKED_CONNECTION_TIMEOUT: int = 300
    RABBITMQ_CHANNEL_POOL_SIZE: int = 10
    RABBITMQ_POOL_ACQUIRE_TIMEOUT: int = 5

    def get_url(self) -> str | None:
        if (
            self.RABBITMQ_HOST is None
            or self.RABBITMQ_USER is None
            or self.RABBITMQ_PASSWORD is None
        ):
            return None

        vhost = self.RABBITMQ_VHOST.strip() or "/"
        if not vhost.startswith("/"):
            vhost = f"/{vhost}"

        return (
            f"amqp://{self.RABBITMQ_USER}:{self.RABBITMQ_PASSWORD.get_secret_value()}@"
            f"{self.RABBITMQ_HOST}:{self.RABBITMQ_PORT}{vhost}"
            f"?heartbeat={self.RABBITMQ_HEARTBEAT}"
            f"&blocked_connection_timeout={self.RABBITMQ_BLOCKED_CONNECTION_TIMEOUT}"
        )
