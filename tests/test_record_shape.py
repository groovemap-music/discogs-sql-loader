"""Malformed records are dead-lettered as `invalid_shape`; what the producer writes still passes."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from common import WriteAdmission

import tableinator.tableinator as service
from tableinator.batch_processor import BatchConfig, PostgreSQLBatchProcessor
from tableinator.record_shape import LIST_FIELDS, shape_defects
from tests.hashes import content_hash


# Copied from discogs-ingestion at the commit contracts/catalog-events/v1/source.json pins.
PRODUCER = Path(__file__).parent / "fixtures" / "producer"
GOOD = {"id": "7", "sha256": content_hash("good")}


def _events() -> list[Any]:
    """Every data event in the producer's own end-to-end output, with the file it came from."""
    return [
        pytest.param(json.loads(line), id=f"{path.stem}-{number}")
        for path in sorted(PRODUCER.glob("*.ndjson"))
        for number, line in enumerate(path.read_text().splitlines())
        if json.loads(line)["type"] == "data"
    ]


def _bodies() -> list[Any]:
    """The contract's fixture bodies. Their envelope is a placeholder (an empty hash), so it gets a real one."""
    return [
        pytest.param({**json.loads(path.read_text()), "sha256": content_hash(path.stem), "dump_version": "20260101"}, id=path.stem)
        for path in sorted(PRODUCER.glob("*.data.json"))
    ]


async def _both_paths(data: dict[str, Any], data_type: str) -> tuple[bool, str | None, bool]:
    """Return (handler accepts, handler's error type, batch processor accepts)."""
    message = AsyncMock(body=b"{}")
    terminal = MagicMock()
    valid = await service._validate_record(message, dict(data), data_type, terminal)
    processor = PostgreSQLBatchProcessor(MagicMock(), BatchConfig(), WriteAdmission(1))
    ack, nack = AsyncMock(), AsyncMock()
    accepted = await processor.add_message(data_type, dict(data), ack, nack)
    assert nack.await_count == (0 if accepted else 1)
    assert processor.had_dlq_nacks(data_type) is not accepted
    return valid, terminal.call_args.args[1] if terminal.called else None, accepted


def test_the_producer_fixtures_cover_every_type() -> None:
    assert len(_events()) == len(_bodies()) == len(service.DATA_TYPES)


@pytest.mark.asyncio
@pytest.mark.parametrize("event", [*_events(), *_bodies()])
async def test_every_producer_fixture_passes(event: dict[str, Any]) -> None:
    data_type = event["id"].rsplit("-", 1)[1]
    assert await _both_paths(event, data_type) == (True, None, True)


@pytest.mark.asyncio
@pytest.mark.parametrize("field", LIST_FIELDS)
@pytest.mark.parametrize("value", [5, "x", {"artist": []}, True, None], ids=["number", "string", "object", "boolean", "null"])
async def test_a_list_field_that_is_not_a_list_is_dead_lettered(field: str, value: object) -> None:
    assert await _both_paths({**GOOD, field: value}, "releases") == (False, "invalid_shape", False)


@pytest.mark.asyncio
@pytest.mark.parametrize("sha256", ["h", "a" * 63, "a" * 65, "g" * 64, "a" * 5000, "a" * 64 + "\n", "\uff11" * 64])
async def test_a_hash_that_is_not_64_hex_characters_is_dead_lettered(sha256: str) -> None:
    assert await _both_paths({**GOOD, "sha256": sha256}, "releases") == (False, "invalid_shape", False)


@pytest.mark.asyncio
async def test_a_missing_or_empty_list_is_valid() -> None:
    assert await _both_paths(GOOD, "releases") == (True, None, True)
    assert await _both_paths({**GOOD, **{field: [] for field in LIST_FIELDS}}, "releases") == (True, None, True)


def test_defects_name_fields_only() -> None:
    assert shape_defects({"artists": "secret", "genres": [], "styles": None, "sha256": "secret"}) == ["artists", "styles", "sha256"]
