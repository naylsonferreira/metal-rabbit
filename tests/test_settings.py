from metal_rabbit.settings import MetalRabbitSettings


def test_get_url_returns_none_when_host_missing():
    settings = MetalRabbitSettings(RABBITMQ_USER="guest", RABBITMQ_PASSWORD="guest")
    assert settings.get_url() is None


def test_get_url_returns_none_when_credentials_missing():
    settings = MetalRabbitSettings(RABBITMQ_HOST="localhost")
    assert settings.get_url() is None


def test_get_url_builds_amqp_url():
    settings = MetalRabbitSettings(
        RABBITMQ_HOST="rabbit.local",
        RABBITMQ_PORT=5678,
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="secret",
        RABBITMQ_VHOST="jobs",
    )
    assert settings.get_url() == "amqp://guest:secret@rabbit.local:5678/jobs"


def test_get_url_prepends_slash_to_vhost():
    settings = MetalRabbitSettings(
        RABBITMQ_HOST="localhost",
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="guest",
        RABBITMQ_VHOST="myvhost",
    )
    assert settings.get_url() == "amqp://guest:guest@localhost:5672/myvhost"


def test_get_url_default_vhost():
    settings = MetalRabbitSettings(
        RABBITMQ_HOST="localhost",
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="guest",
    )
    assert settings.get_url() == "amqp://guest:guest@localhost:5672//"


def test_get_parameters_returns_none_when_incomplete():
    settings = MetalRabbitSettings()
    assert settings.get_parameters() is None


def test_get_parameters_sets_heartbeat_and_timeout():
    settings = MetalRabbitSettings(
        RABBITMQ_HOST="localhost",
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="guest",
        RABBITMQ_HEARTBEAT=120,
        RABBITMQ_BLOCKED_CONNECTION_TIMEOUT=60,
    )
    params = settings.get_parameters()
    assert params is not None
    assert params.heartbeat == 120
    assert params.blocked_connection_timeout == 60
