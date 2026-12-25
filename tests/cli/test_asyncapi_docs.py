import json
from collections.abc import Callable
from pathlib import Path
from typing import Any, TextIO
from unittest.mock import patch

import httpx2
import pytest
import yaml
from typer.testing import CliRunner

from faststream._internal.cli.main import cli
from tests.cli import interfaces
from tests.marks import require_aiokafka, skip_macos, skip_windows

json_asyncapi_doc = """
{
  "asyncapi": "2.6.0",
  "defaultContentType": "application/json",
  "info": {
    "title": "FastStream",
    "version": "0.1.0"
  },
  "servers": {
    "development": {
      "url": "localhost:9092",
      "protocol": "kafka",
      "protocolVersion": "auto"
    }
  },
  "channels": {
    "input_data:OnInputData": {
      "servers": [
        "development"
      ],
      "bindings": {
        "kafka": {
          "topic": "input_data",
          "bindingVersion": "0.4.0"
        }
      },
      "subscribe": {
        "message": {
          "$ref": "#/components/messages/input_data:OnInputData:Message"
        }
      }
    }
  },
  "components": {
    "messages": {
      "input_data:OnInputData:Message": {
        "title": "input_data:OnInputData:Message",
        "correlationId": {
          "location": "$message.header#/correlation_id"
        },
        "payload": {
          "$ref": "#/components/schemas/DataBasic"
        }
      }
    },
    "schemas": {
      "DataBasic": {
        "properties": {
          "data": {
            "type": "number"
          }
        },
        "required": [
          "data"
        ],
        "title": "DataBasic",
        "type": "object"
      }
    }
  }
}
"""

yaml_asyncapi_doc = """
asyncapi: 2.6.0
defaultContentType: application/json
info:
  title: FastStream
  version: 0.1.0
  description: ''
servers:
  development:
    url: 'localhost:9092'
    protocol: kafka
    protocolVersion: auto
channels:
  'input_data:OnInputData':
    servers:
      - development
    bindings: null
    kafka:
      topic: input_data
      bindingVersion: 0.4.0
    subscribe: null
    message:
      $ref: '#/components/messages/input_data:OnInputData:Message'
components:
  messages:
    'input_data:OnInputData:Message':
      title: 'input_data:OnInputData:Message'
      correlationId:
        location: '$message.header#/correlation_id'
      payload:
        $ref: '#/components/schemas/DataBasic'
  schemas:
    DataBasic:
      properties:
        data: null
        title: Data
        type: number
      required:
        - data
      title: DataBasic
      type: object
"""


app_code = """
from pydantic import BaseModel, Field, NonNegativeFloat

from faststream import FastStream, Logger
from faststream.specification import AsyncAPI
from faststream.kafka import KafkaBroker


class DataBasic(BaseModel):
    data: NonNegativeFloat = Field(
        ..., examples=[0.5], description="Float data example"
    )


broker = KafkaBroker("localhost:9092")
app = FastStream(broker, specification=AsyncAPI())


@broker.publisher("output_data")
@broker.subscriber("input_data")
async def on_input_data(msg: DataBasic, logger: Logger) -> DataBasic:
    logger.info(msg)
    return DataBasic(data=msg.data + 1.0)
"""


@pytest.mark.slow()
@require_aiokafka
@skip_windows
@pytest.mark.parametrize(
    ("commands", "load_schema"),
    (
        pytest.param(
            [],
            json.load,
            id="json",
        ),
        pytest.param(
            ["--yaml"],
            lambda f: yaml.load(f, Loader=yaml.BaseLoader),
            id="yaml",
        ),
    ),
)
def test_gen_asyncapi_for_kafka_app(
    commands: list[str],
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
    load_schema: Callable[[TextIO], Any],
) -> None:
    with (
        generate_template(app_code) as app_path,
        faststream_cli(
            "faststream",
            "docs",
            "gen",
            f"{app_path.stem}:app",
            "--out",
            str(app_path.parent / "schema.json"),
            *commands,
        ) as cli_thread,
    ):
        cli_thread.wait_for_stderr("Your project AsyncAPI scheme")

        assert cli_thread.process

        schema_path = app_path.parent / "schema.json"
        assert schema_path.exists()

        with schema_path.open() as f:
            schema = load_schema(f)

        assert schema
        schema_path.unlink()


@pytest.mark.slow()
@skip_windows
def test_gen_wrong_path(faststream_cli: Any) -> None:
    with faststream_cli("faststream", "docs", "gen", "non_existent:app") as cli:
        assert cli.wait_for_stderr("No such file or directory")


@skip_windows
@skip_macos  # MacOS GHArunner doesn't allow to run 0.0.0.0 process
@require_aiokafka
@pytest.mark.slow()
@pytest.mark.flaky(reruns=3, reruns_delay=1)
def test_serve_asyncapi_docs_from_app(
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
) -> None:
    with (
        generate_template(app_code) as app_path,
        faststream_cli(
            "faststream", "docs", "serve", "--host", "0.0.0.0", f"{app_path.stem}:app"
        ) as cli,
    ):
        cli.wait_for_stderr("Please, do not use it in production.")

        try:
            response = httpx2.get("http://0.0.0.0:8000")
        except Exception as e:
            raise RuntimeError(cli.stderr) from e

        assert "<title>FastStream AsyncAPI</title>" in response.text
        assert response.status_code == 200


@skip_windows
@require_aiokafka
def test_serve_asyncapi_docs_from_app_with_reload(
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
) -> None:
    with (
        generate_template(app_code) as app_path,
        faststream_cli(
            "faststream",
            "docs",
            "serve",
            f"{app_path.stem}:app",
            "--reload",
        ) as cli,
    ):
        assert cli.wait_for_stderr("HTTPServer running on http://localhost:8000"), (
            cli.stderr
        )


@skip_windows
@skip_macos  # HTTPServer readiness times out on macOS runners.
@require_aiokafka
@pytest.mark.slow()
@pytest.mark.parametrize(
    ("doc_filename", "doc"),
    (
        pytest.param("asyncapi.json", json_asyncapi_doc, id="json_schema"),
        pytest.param("asyncapi.yaml", yaml_asyncapi_doc, id="yaml_schema"),
    ),
)
def test_serve_asyncapi_docs_from_file(
    doc_filename: str,
    doc: str,
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
) -> None:
    with (
        generate_template(doc, filename=doc_filename) as doc_path,
        faststream_cli(
            "faststream",
            "docs",
            "serve",
            "--host",
            "127.0.0.1",
            str(doc_path),
            readiness_url="http://127.0.0.1:8000/",
        ),
    ):
        response = httpx2.get("http://127.0.0.1:8000/")

        assert "<title>FastStream AsyncAPI</title>" in response.text
        assert response.status_code == 200


@pytest.mark.parametrize(
    "extension", (pytest.param("json", id="json"), pytest.param("yaml", id="yaml"))
)
def test_serve_preserves_replies(
    runner: CliRunner,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    extension: str,
) -> None:
    channel = {"$ref": "#/channels/responses"}
    address = {
        "location": "$message.header#/reply_to",
        "description": "Return address",
        "x-source": "caller",
    }
    replies = {
        "channelOnly": {"channel": channel},
        "inline": {"address": address, "x-extra": True},
        "byReference": {"$ref": "#/components/replies/Response"},
        "addressReference": {
            "channel": channel,
            "address": {"$ref": "#/components/replyAddresses/Inbox"},
        },
    }
    document = {
        "asyncapi": "3.0.0",
        "info": {"title": "RPC", "version": "1.0"},
        "channels": {
            "requests": {"address": "requests", "messages": {}},
            "responses": {"messages": {}},
        },
        "operations": {
            name: {
                "action": "receive",
                "channel": {"$ref": "#/channels/requests"},
                "reply": reply,
            }
            for name, reply in replies.items()
        },
        "components": {
            "replies": {"Response": {"channel": channel}},
            "replyAddresses": {"Inbox": address},
        },
    }
    path = tmp_path / f"schema.{extension}"
    path.write_text(
        json.dumps(document) if extension == "json" else yaml.safe_dump(document),
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    with patch("faststream._internal.cli.docs.serve_app") as serve:
        result = runner.invoke(cli, ["docs", "serve", path.name])

    assert result.exit_code == 0, result.output
    served = serve.call_args.args[0].to_jsonable()
    assert {k: v["reply"] for k, v in served["operations"].items()} == replies
    assert served["components"]["replies"] == {"Response": {"channel": channel}}
    assert served["components"]["replyAddresses"] == {"Inbox": address}


@skip_windows
def test_serve_asyncapi_yaml_unquoted_scalar_reports_hint(
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
) -> None:
    """Regression for #2709: the exact reproduction from the issue.

    `protocolVersion: ! "3.2"` should round-trip to the string `"3.2"` per the YAML
    1.2 failsafe schema, but PyYAML coerces it to a float that fails AsyncAPI
    validation. The CLI must surface the per-version validation errors and hint
    that the value should be quoted.
    """
    bad_doc = yaml_asyncapi_doc.replace(
        "protocolVersion: auto",
        'protocolVersion: ! "3.2"',
    )
    with (
        generate_template(bad_doc, filename="asyncapi.yaml") as doc_path,
        faststream_cli("faststream", "docs", "serve", str(doc_path)) as cli,
    ):
        cli.wait_for_stderr("not supported", timeout=5.0)
        cli.wait(timeout=5.0)

        stderr = cli.stderr
        assert cli.process is not None
        assert cli.process.returncode == 1, stderr
        assert "AsyncAPI v3.0 validation errors" in stderr, stderr
        assert "AsyncAPI v2.6 validation errors" in stderr, stderr
        assert "Hint: YAML parses bare `3.2`" in stderr, stderr
        # The hint must appear exactly once, not once per AsyncAPI version.
        assert stderr.count("Hint: YAML parses") == 1, stderr


@skip_windows
def test_serve_asyncapi_json_numeric_scalar_omits_yaml_hint(
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
) -> None:
    """The YAML-specific quoting hint must not appear for `.json` inputs.

    A numeric scalar in a JSON document is a genuine schema error, not a PyYAML
    coercion, so the hint would only mislead there.
    """
    bad_doc = json_asyncapi_doc.replace(
        '"protocolVersion": "auto"',
        '"protocolVersion": 3.2',
    )
    with (
        generate_template(bad_doc, filename="asyncapi.json") as doc_path,
        faststream_cli("faststream", "docs", "serve", str(doc_path)) as cli,
    ):
        cli.wait_for_stderr("not supported", timeout=5.0)
        cli.wait(timeout=5.0)

        stderr = cli.stderr
        assert cli.process is not None
        assert cli.process.returncode == 1, stderr
        assert "Hint: YAML parses" not in stderr, stderr


@skip_windows
def test_serve_asyncapi_reports_yaml_parse_error(
    generate_template: interfaces.GenerateTemplateFactory,
    faststream_cli: interfaces.FastStreamCLIFactory,
) -> None:
    """Regression for #2709: malformed YAML surfaces the parser's error.

    A syntactically invalid document should report the parse failure directly
    instead of failing silently.
    """
    bad_yaml = "asyncapi: 2.6.0\nfoo: [unclosed\n"
    with (
        generate_template(bad_yaml, filename="asyncapi.yaml") as doc_path,
        faststream_cli("faststream", "docs", "serve", str(doc_path)) as cli,
    ):
        cli.wait_for_stderr("Failed to parse YAML file", timeout=5.0)
        cli.wait(timeout=5.0)

        stderr = cli.stderr
        assert cli.process is not None
        assert cli.process.returncode == 1, stderr
        assert "Failed to parse YAML file" in stderr, stderr
