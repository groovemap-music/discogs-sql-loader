"""Contracts for installing the image's dependencies from uv.lock, hash-verified."""

import importlib.util
import re
import shlex
import shutil
import subprocess
import tomllib
from pathlib import Path
from typing import Any

import pytest
from packaging.markers import Marker


ROOT = Path(__file__).parent.parent
SPEC = importlib.util.spec_from_file_location("check_image_deps", ROOT / "scripts" / "check-image-deps.py")
assert SPEC and SPEC.loader
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

DOCKERFILE = (ROOT / "Dockerfile").read_text()
PYPROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text())
LOCK = tomllib.loads((ROOT / "uv.lock").read_text())
# The two platforms the release publishes.
MACHINES = ("x86_64", "aarch64")


def image_environment(machine: str) -> dict[str, str]:
    return {
        "implementation_name": "cpython",
        "implementation_version": "3.14.7",
        "os_name": "posix",
        "platform_machine": machine,
        "platform_python_implementation": "CPython",
        "platform_release": "6.0.0",
        "platform_system": "Linux",
        "platform_version": "#1 SMP",
        "python_full_version": "3.14.7",
        "python_version": "3.14",
        "sys_platform": "linux",
    }


def dockerfile_export_arguments() -> list[str]:
    match = re.search(r"RUN uv (export .*?) >/dev/null", DOCKERFILE.replace("\\\n", " "))
    assert match, "the Dockerfile must export its requirements from uv.lock"
    arguments = shlex.split(match[1])
    output = arguments.index("--output-file")
    return arguments[:output] + arguments[output + 2 :]


def test_dockerfile_installs_only_hash_verified_locked_packages() -> None:
    commands = DOCKERFILE.replace("\\\n", " ")
    installs = [command.strip() for command in re.findall(r"uv pip install [^&\n]+", commands)]

    assert "COPY uv.lock ./" in DOCKERFILE
    assert "--frozen" in dockerfile_export_arguments()
    assert "--no-hashes" not in DOCKERFILE
    assert len(installs) == 2
    assert "--require-hashes" in installs[0]
    assert "--requirements /tmp/requirements.txt" in installs[0]
    # No install may resolve: that is how an unlocked, unhashed version reaches the image.
    assert all("--no-deps" in command for command in installs)
    assert installs[1].endswith("/wheels/*.whl .")
    assert "uv pip check --python /app/.venv/bin/python" in commands


@pytest.mark.parametrize("machine", MACHINES)
def test_dockerfile_export_is_the_locked_runtime_set(machine: str) -> None:
    uv = shutil.which("uv")
    assert uv is not None
    exported = subprocess.run(  # noqa: S603 - arguments come from the repository's own Dockerfile
        [uv, *dockerfile_export_arguments()], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout

    environment = image_environment(machine)
    pins: dict[str, str] = {}
    hashed: set[str] = set()
    current = None
    for line in exported.splitlines():
        if pin := re.match(r"(?P<name>[A-Za-z0-9._-]+)==(?P<version>[^\s;\\]+)(?:\s*;(?P<marker>[^\\]+))?", line):
            current = None
            if pin["marker"] is None or Marker(pin["marker"].strip()).evaluate(environment):
                current = check.normalize(pin["name"])
                pins[current] = pin["version"]
        elif current and line.strip().startswith("--hash=sha256:"):
            hashed.add(current)
        else:
            assert not line or line.lstrip().startswith(("#", "--hash=")), f"unpinned requirement: {line!r}"

    expected = check.expected_distributions(PYPROJECT, LOCK, environment)
    # These two are installed from the prepared wheel and the source tree, not from the export.
    del expected["groovemap-runtime"], expected["groovemap-discogs-sql-loader"]
    assert pins == expected
    assert hashed == set(pins)


@pytest.mark.parametrize("machine", MACHINES)
def test_expected_set_follows_declared_extras_not_the_dev_override(machine: str) -> None:
    expected = check.expected_distributions(PYPROJECT, LOCK, image_environment(machine))

    assert {"groovemap-discogs-sql-loader", "groovemap-runtime", "pamqp", "psycopg-binary", "opentelemetry-sdk", "pika"} <= set(expected)
    assert not {"neo4j", "neo4j-rust-ext", "pytz", "tzdata", "pytest", "groovemap-database-schema"} & set(expected)


def test_dev_override_leaves_the_locked_runtime_extras_as_declared() -> None:
    """An override replaces the project's own requirement too, so a wider override would put the
    extra (neo4j) into the `--no-dev` set the image installs. The dev group carries it instead."""
    override = next(requirement for requirement in PYPROJECT["tool"]["uv"]["override-dependencies"] if requirement.startswith("groovemap-runtime"))
    declared = next(requirement for requirement in PYPROJECT["project"]["dependencies"] if requirement.startswith("groovemap-runtime"))
    extras = re.compile(r"\[([^\]]*)\]")

    assert extras.search(override)[1] == extras.search(declared)[1]  # type: ignore[index]
    assert any(requirement.startswith("neo4j-rust-ext") for requirement in PYPROJECT["dependency-groups"]["dev"])


def test_expected_set_rejects_an_ambiguous_lock() -> None:
    lock: dict[str, Any] = {"package": [{"name": "pamqp", "version": "4.0.1"}, {"name": "pamqp", "version": "6.0.0"}]}

    with pytest.raises(ValueError, match="more than one entry for pamqp"):
        check.expected_distributions(PYPROJECT, lock, image_environment("x86_64"))


EXPECTED = {"pamqp": "4.0.1", "psycopg-binary": "3.3.5"}


def test_matching_environment_passes() -> None:
    assert check.compare(EXPECTED, [["pamqp", "4.0.1"], ["psycopg_binary", "3.3.5"]]) == []


@pytest.mark.parametrize(
    ("installed", "message"),
    [
        ([["pamqp", "6.0.0"], ["psycopg-binary", "3.3.5"]], "pamqp: installed 6.0.0 but uv.lock pins 4.0.1"),
        ([["pamqp", "4.0.1"]], "locked distribution not installed: psycopg-binary==3.3.5"),
        ([["pamqp", "4.0.1"], ["psycopg-binary", "3.3.5"], ["neo4j", "6.3.1"]], "outside the locked runtime set: neo4j==6.3.1"),
        ([["pamqp", "6.0.0"], ["pamqp", "4.0.1"], ["psycopg-binary", "3.3.5"]], "installed more than once: pamqp"),
    ],
)
def test_mismatched_environment_fails(installed: list[list[str]], message: str) -> None:
    assert any(message in error for error in check.compare(EXPECTED, installed))


def test_image_recipe_runs_the_dependency_check() -> None:
    justfile = (ROOT / "Justfile").read_text()

    assert "    uv run python scripts/check-image-deps.py discogs-sql-loader:local\n" in justfile
