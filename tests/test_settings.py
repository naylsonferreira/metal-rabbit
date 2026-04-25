from metal_rabbit.settings import MetalRabbitSettings


def _settings(**kwargs) -> MetalRabbitSettings:
    return MetalRabbitSettings(_env_file=None, **kwargs)


def test_get_url_returns_none_when_host_missing(monkeypatch):
    monkeypatch.delenv("RABBITMQ_HOST", raising=False)
    settings = _settings(RABBITMQ_USER="guest", RABBITMQ_PASSWORD="guest")
    assert settings.get_url() is None


def test_get_url_returns_none_when_credentials_missing(monkeypatch):
    monkeypatch.delenv("RABBITMQ_USER", raising=False)
    monkeypatch.delenv("RABBITMQ_PASSWORD", raising=False)
    settings = _settings(RABBITMQ_HOST="localhost")
    assert settings.get_url() is None


def test_get_url_builds_amqp_url():
    settings = _settings(
        RABBITMQ_HOST="rabbit.local",
        RABBITMQ_PORT=5678,
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="secret",
        RABBITMQ_VHOST="jobs",
        RABBITMQ_HEARTBEAT=600,
        RABBITMQ_BLOCKED_CONNECTION_TIMEOUT=300,
    )
    url = settings.get_url()
    assert url is not None
    base, _, query = url.partition("?")
    assert base == "amqp://guest:secret@rabbit.local:5678/jobs"
    assert "heartbeat=600" in query
    assert "blocked_connection_timeout=300" in query


def test_get_url_prepends_slash_to_vhost():
    settings = _settings(
        RABBITMQ_HOST="localhost",
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="guest",
        RABBITMQ_VHOST="myvhost",
    )
    url = settings.get_url()
    assert url is not None
    base, _, _ = url.partition("?")
    assert base == "amqp://guest:guest@localhost:5672/myvhost"


def test_get_url_default_vhost():
    settings = _settings(
        RABBITMQ_HOST="localhost",
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="guest",
    )
    url = settings.get_url()
    assert url is not None
    base, _, _ = url.partition("?")
    assert base == "amqp://guest:guest@localhost:5672/"


def test_get_url_includes_heartbeat_and_timeout():
    settings = _settings(
        RABBITMQ_HOST="localhost",
        RABBITMQ_USER="guest",
        RABBITMQ_PASSWORD="guest",
        RABBITMQ_HEARTBEAT=120,
        RABBITMQ_BLOCKED_CONNECTION_TIMEOUT=60,
    )
    url = settings.get_url()
    assert url is not None
    assert "heartbeat=120" in url
    assert "blocked_connection_timeout=60" in url
