"""README's "Run it locally" must be enough to start the loader and get a first row.

The required variables are read from the loader's own startup error, not listed here, so a
variable added to `TableinatorConfig.from_env` fails this test until the README names it.
Nothing here connects to PostgreSQL or RabbitMQ: the helper script's connections are faked.
"""

import importlib.util
import json
import re
import shlex
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import pytest

from tableinator.config import TableinatorConfig


if TYPE_CHECKING:
    from types import ModuleType


ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text()
OPERATIONS = (ROOT / "docs" / "operations.md").read_text()
PINNED_IMAGE = re.compile(r"\$\{(?:RABBITMQ_RECOVERY_IMAGE|POSTGRES_INTEGRATION_IMAGE):-([^}]+)\}")


def _section(text: str, heading: str) -> str:
    start = text.index(f"\n{heading}\n")
    end = text.find("\n## ", start + 1)
    return text[start : end if end != -1 else len(text)]


SECTION = _section(README, "## Run it locally")


def _exports() -> dict[str, str]:
    """The `export NAME=value` lines the section tells the reader to paste."""
    exports: dict[str, str] = {}
    for line in SECTION.splitlines():
        stripped = line.strip()
        if stripped.startswith("export "):
            name, _, value = stripped.removeprefix("export ").partition("=")
            exports[name] = value
    return exports


def _load_helper() -> ModuleType:
    spec = importlib.util.spec_from_file_location("local_stack", ROOT / "scripts" / "local-stack.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


helper = _load_helper()


@pytest.fixture
def empty_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    import os

    for name in list(os.environ):
        monkeypatch.delenv(name)
    return monkeypatch


@pytest.fixture
def readme_env(empty_env: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name, value in _exports().items():
        empty_env.setenv(name, value)
    return empty_env


def _required_variables() -> list[str]:
    with pytest.raises(ValueError, match="Missing required environment variables: ") as raised:
        TableinatorConfig.from_env()
    return str(raised.value).removeprefix("Missing required environment variables: ").split(", ")


@pytest.mark.usefixtures("empty_env")
def test_every_variable_the_loader_requires_is_exported_and_explained() -> None:
    required = _required_variables()
    assert required, "from_env reported no required variables"
    exports = _exports()
    for name in required:
        assert exports.get(name), f"{name} is required but the section exports no value for it"
        assert f"| `{name}` |" in SECTION, f"{name} is required but the section's table does not explain it"


@pytest.mark.usefixtures("readme_env")
def test_the_exports_alone_configure_the_loader_for_loopback_services() -> None:
    config = TableinatorConfig.from_env()
    assert urlsplit(config.amqp_connection).hostname == "127.0.0.1"
    assert helper.postgres_params(config)["host"] == "127.0.0.1"
    assert config.health_port == 8002


def test_every_exported_variable_is_a_documented_setting() -> None:
    exports = _exports()
    assert exports
    for name in exports:
        assert f"`{name}`" in OPERATIONS, f"{name} is exported but docs/operations.md does not document it"
        assert f"`{name}" in SECTION, f"{name} is exported but the section never says why"


def test_exported_credentials_are_placeholders() -> None:
    for name, value in _exports().items():
        if "PASSWORD" in name:
            assert value == "local-placeholder", f"{name} must be a placeholder, never a credential"


def test_section_starts_the_two_pinned_images_the_integration_lanes_use() -> None:
    pinned = set(PINNED_IMAGE.findall((ROOT / "scripts" / "test-consumer-recovery.sh").read_text()))
    assert len(pinned) == 2
    runs = [shlex.split(line.strip()) for line in SECTION.splitlines() if line.strip().startswith("docker run ")]
    assert len(runs) == 2
    assert {run[-1] for run in runs} == pinned
    for run in runs:
        assert "--rm" in run, "local containers must be throwaway"
        published = run[run.index("--publish") + 1]
        assert published.startswith("127.0.0.1:"), "local containers publish on loopback only"


def test_section_names_the_schema_step_and_its_recipes_exist() -> None:
    justfile = (ROOT / "Justfile").read_text()
    for recipe, step in (("local-schema", "schema"), ("local-publish-sample", "publish-sample")):
        assert f"just {recipe}" in SECTION
        assert f"\n{recipe}:\n    uv run python scripts/local-stack.py {step}\n" in justfile
    assert "database-schema" in SECTION


def test_sample_message_shown_is_the_one_published() -> None:
    shown = re.search(r"```json\n\s*(\{.*\})\n", SECTION)
    assert shown is not None
    record = helper.sample_record()
    assert json.loads(shown.group(1)) == record
    assert record["id"] and isinstance(record["id"], str)
    assert re.fullmatch(r"[0-9a-f]{64}", record["sha256"])
    assert f"`{record['name']}`" in SECTION


@pytest.mark.parametrize(
    ("host", "expected"), [("localhost", True), ("127.0.0.1", True), ("[::1]", True), ("::1", True), ("rabbitmq", False), ("10.0.0.5", False)]
)
def test_loopback_detection(host: str, expected: bool) -> None:
    assert helper.is_loopback(host) is expected


def test_helpers_refuse_a_non_loopback_host(readme_env: pytest.MonkeyPatch) -> None:
    readme_env.setenv("POSTGRES_HOST", "db.example.internal")
    readme_env.setenv("RABBITMQ_HOST", "rabbitmq")
    config = TableinatorConfig.from_env()
    with pytest.raises(SystemExit, match="POSTGRES_HOST must be loopback"):
        helper.postgres_params(config)
    with pytest.raises(SystemExit, match="RABBITMQ_HOST must be loopback"):
        helper.amqp_host(config)


@pytest.mark.usefixtures("empty_env")
def test_helper_reports_missing_variables_like_the_loader(capsys: pytest.CaptureFixture[str]) -> None:
    assert helper.main(["schema"]) == 2
    assert "Missing required environment variables: POSTGRES_HOST" in capsys.readouterr().err


@pytest.mark.asyncio
@pytest.mark.usefixtures("readme_env")
async def test_publish_sample_sends_the_record_to_the_artists_exchange(monkeypatch: pytest.MonkeyPatch) -> None:
    published: list[tuple[str, Any, str]] = []
    channel_kwargs: dict[str, Any] = {}

    class Exchange:
        def __init__(self, name: str) -> None:
            self.name = name

        async def publish(self, message: Any, routing_key: str) -> None:
            published.append((self.name, message, routing_key))

    class Channel:
        async def get_exchange(self, name: str) -> Exchange:
            return Exchange(name)

    class Connection:
        closed = False

        async def channel(self, **kwargs: Any) -> Channel:
            channel_kwargs.update(kwargs)
            return Channel()

        async def close(self) -> None:
            Connection.closed = True

    async def connect(url: str) -> Connection:
        assert urlsplit(url).hostname == "127.0.0.1"
        return Connection()

    monkeypatch.setattr(helper.aio_pika, "connect", connect)
    record = await helper.publish_sample(TableinatorConfig.from_env())
    assert record == helper.sample_record()
    assert channel_kwargs == {"on_return_raises": True}
    [(exchange, message, routing_key)] = published
    assert exchange == "groovemap-discogs-artists"
    assert routing_key == ""
    assert json.loads(message.body) == record
    assert Connection.closed


@pytest.mark.asyncio
@pytest.mark.usefixtures("readme_env")
async def test_schema_step_applies_database_schema_with_the_loader_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    class Pool:
        def __init__(self, *, connection_params: dict[str, Any], **_kwargs: Any) -> None:
            seen["params"] = connection_params

        async def initialize(self) -> None:
            seen["initialized"] = True

        async def close(self) -> None:
            seen["closed"] = True

    async def create(pool: Pool) -> int:
        seen["pool"] = pool
        return 0

    monkeypatch.setattr(helper, "AsyncPostgreSQLPool", Pool)
    monkeypatch.setattr(helper, "create_postgres_schema", create)
    assert await helper.apply_schema(TableinatorConfig.from_env()) == 0
    exports = _exports()
    assert seen["params"]["host"] == exports["POSTGRES_HOST"]
    assert seen["params"]["port"] == int(exports["POSTGRES_PORT"])
    assert seen["params"]["dbname"] == exports["POSTGRES_DATABASE"]
    assert seen["params"]["user"] == exports["POSTGRES_USERNAME"]
    assert seen["initialized"]
    assert seen["closed"]
