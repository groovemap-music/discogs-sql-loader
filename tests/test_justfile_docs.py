"""`just --list` shows each recipe's last comment line, so that line must stand on its own."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).parent.parent
MAX_DOC_LENGTH = 100


def _recipes() -> dict[str, str | None]:
    just = shutil.which("just")
    if just is None:
        pytest.fail("just is required to read the Justfile's recipe descriptions")
    dump = subprocess.run(  # noqa: S603
        [just, "--justfile", str(ROOT / "Justfile"), "--dump", "--dump-format", "json"],
        check=True,
        capture_output=True,
        text=True,
    )
    return {name: recipe["doc"] for name, recipe in json.loads(dump.stdout)["recipes"].items()}


def _problem(doc: str | None) -> str | None:
    if not doc:
        return "has no description"
    if not doc[0].isupper():
        return f"starts with a lowercase letter, so it is likely the tail of a longer comment: {doc!r}"
    if not doc.endswith("."):
        return f"does not end in a period: {doc!r}"
    if len(doc) >= MAX_DOC_LENGTH:
        return f"is {len(doc)} characters, limit is {MAX_DOC_LENGTH - 1}: {doc!r}"
    return None


def test_every_recipe_has_a_complete_one_line_description() -> None:
    problems = {name: issue for name, doc in _recipes().items() if (issue := _problem(doc))}
    assert not problems, problems


@pytest.mark.parametrize(
    "doc",
    [None, "", "is disabled in RabbitMQ.", "Starts a thing", "X" * 100],
)
def test_description_rule_rejects_fragments(doc: str | None) -> None:
    assert _problem(doc) is not None


def test_description_rule_accepts_a_sentence() -> None:
    assert _problem("Lint the repository with ruff.") is None
