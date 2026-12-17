import os
from urllib.parse import quote

import httpx
import pytest
from aiormq.exceptions import ChannelPreconditionFailed

from metal_rabbit.client import MetalRabbitClient
from metal_rabbit.settings import MetalRabbitSettings


@pytest.mark.e2e
async def test_declare_queue_when_arguments_are_given_then_the_broker_applies_them(
    rabbitmq_client, unique
):
    await rabbitmq_client.declare_queue(
        f"{unique}_q", arguments={"x-message-ttl": 60000}
    )

    with pytest.raises((ChannelPreconditionFailed, Exception)) as raised:
        await rabbitmq_client.declare_queue(f"{unique}_q")

    assert "PRECONDITION_FAILED" in str(raised.value)


@pytest.mark.e2e
async def test_ensure_direct_topology_when_dead_letter_is_set_then_queue_declares_the_dlx(
    rabbitmq_client, dead_letter_config
):
    await rabbitmq_client.ensure_direct_topology(dead_letter_config)

    async with rabbitmq_client.channel_session() as channel:
        queue = await channel.get_queue(dead_letter_config.resolved_dead_letter_queue)
        assert queue is not None
    with pytest.raises(Exception) as raised:
        await rabbitmq_client.declare_queue(dead_letter_config.queue_name)
    assert "PRECONDITION_FAILED" in str(raised.value)


@pytest.mark.e2e
async def test_ensure_direct_topology_when_queue_already_exists_without_dlx_then_still_declares(
    rabbitmq_client, config
):
    await rabbitmq_client.declare_exchange(exchange_name=config.exchange_name)
    await rabbitmq_client.declare_queue(config.queue_name)

    await rabbitmq_client.ensure_direct_topology(config)


@pytest.mark.e2e
async def test_ensure_direct_topology_when_queue_exists_and_dead_letter_is_added_then_fails(
    rabbitmq_client, config, dead_letter_config
):
    await rabbitmq_client.ensure_direct_topology(config)
    migrating = dead_letter_config.model_copy(
        update={
            "exchange_name": config.exchange_name,
            "queue_name": config.queue_name,
            "routing_key": config.routing_key,
        }
    )

    with pytest.raises(Exception) as raised:
        await rabbitmq_client.ensure_direct_topology(migrating)

    assert "PRECONDITION_FAILED" in str(raised.value)


@pytest.fixture
def reserved_credentials(unique) -> dict[str, str]:
    return {
        "user": f"{unique}_u@x",
        "password": "p@ss:w/rd#?%&=+ ",
        "vhost": f"{unique}-v h+x",
    }


@pytest.fixture
def management(broker_settings):
    assert broker_settings.RABBITMQ_PASSWORD is not None
    client = httpx.Client(
        base_url=f"http://{broker_settings.RABBITMQ_HOST}:{os.environ.get('RABBITMQ_MANAGEMENT_PORT', '15672')}/api",
        auth=(
            broker_settings.RABBITMQ_USER or "",
            broker_settings.RABBITMQ_PASSWORD.get_secret_value(),
        ),
    )
    yield client
    client.close()


@pytest.fixture
def broker_account(management, reserved_credentials):
    user = reserved_credentials["user"]
    vhost = reserved_credentials["vhost"]
    management.put(
        f"/vhosts/{httpx.URL('').copy_with(path='/' + vhost).path[1:]}"
    ).raise_for_status()
    management.put(
        f"/users/{quote(user, safe='')}",
        json={"password": reserved_credentials["password"], "tags": ""},
    ).raise_for_status()
    management.put(
        f"/permissions/{quote(vhost, safe='')}/{quote(user, safe='')}",
        json={"configure": ".*", "write": ".*", "read": ".*"},
    ).raise_for_status()
    yield reserved_credentials
    management.delete(f"/users/{quote(user, safe='')}")
    management.delete(f"/vhosts/{quote(vhost, safe='')}")


@pytest.mark.e2e
async def test_client_when_credentials_and_vhost_have_reserved_characters_then_it_connects(
    broker_settings, broker_account
):
    settings = MetalRabbitSettings(
        RABBITMQ_HOST=broker_settings.RABBITMQ_HOST,
        RABBITMQ_PORT=broker_settings.RABBITMQ_PORT,
        RABBITMQ_USER=broker_account["user"],
        RABBITMQ_PASSWORD=broker_account["password"],
        RABBITMQ_VHOST=broker_account["vhost"],
    )
    client = MetalRabbitClient(settings=settings)
    await client.start()

    await client.ping()

    await client.close()
