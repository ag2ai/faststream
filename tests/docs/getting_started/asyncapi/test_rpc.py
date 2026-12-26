import json

import pytest
import yaml

from faststream.specification.asyncapi.site import get_asyncapi_html
from tests.marks import require_aiopika


@pytest.mark.rabbit()
@require_aiopika
@pytest.mark.asyncio()
async def test_rpc_reply() -> None:
    from docs.docs_src.getting_started.asyncapi.rpc import app, broker
    from faststream.rabbit import TestRabbitBroker

    async with TestRabbitBroker(broker):
        response = await broker.request({"name": "Ada"}, "greetings")
        assert await response.decode() == {"text": "Hello, Ada!"}

    schema = app.schema.to_specification()
    document = json.loads(schema.to_json())
    assert yaml.safe_load(schema.to_yaml()) == document
    assert f"const schema = {schema.to_json()};" in get_asyncapi_html(schema)
    assert document["operations"]["Greet"]["reply"]["channel"] == {
        "$ref": "#/channels/Greet:Reply",
    }
    assert document["channels"]["Greet:Reply"]["description"] == "Client callback queue"
    assert document["components"]["messages"]["Greet:Reply:Message"]["payload"] == {
        "$ref": "#/components/schemas/Greeting",
    }
