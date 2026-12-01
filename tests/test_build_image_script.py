"""Behavioural guard for scripts/build-image.sh: the isolated Docker config keeps CLI plugins."""

import os
import shutil
import subprocess
from pathlib import Path


ROOT = Path(__file__).parent.parent
BUILD_SCRIPT = ROOT / "scripts" / "build-image.sh"

# Stands in for the docker CLI. It records the --config directory it is given (what the build
# would see) and the build arguments, and never talks to a daemon.
FAKE_DOCKER = """#!/usr/bin/env bash
set -euo pipefail
if [ "$1" = "context" ] && [ "$2" = "ls" ]; then
    echo "default"
    exit 0
fi
if [ "$1" = "context" ] && [ "$2" = "inspect" ]; then
    echo "unix:///fake/docker.sock"
    exit 0
fi
if [ "$1" = "--config" ]; then
    config="$2"
    shift 2
    {
        echo "args: $*"
        echo "docker_host: ${DOCKER_HOST:-}"
        echo "entries: $(ls -A "${config}" | tr '\\n' ' ')"
        if [ -L "${config}/cli-plugins" ]; then
            echo "cli_plugins: $(readlink "${config}/cli-plugins")"
        else
            echo "cli_plugins: none"
        fi
    } > "${FAKE_DOCKER_LOG}"
    exit 0
fi
echo "unexpected docker invocation: $*" >&2
exit 1
"""


def _run_build_script(tmp_path: Path, env_overrides: dict[str, str], *, plugins: bool) -> str:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "docker"
    fake.write_text(FAKE_DOCKER)
    fake.chmod(0o755)

    home = tmp_path / "home"
    if plugins:
        (home / ".docker" / "cli-plugins").mkdir(parents=True)
    else:
        home.mkdir()

    log = tmp_path / "docker.log"
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "HOME": str(home),
        "FAKE_DOCKER_LOG": str(log),
    }
    env.update(env_overrides)
    bash = shutil.which("bash")
    assert bash is not None
    subprocess.run(  # noqa: S603 - runs the repository's own script with a fake docker on PATH
        [bash, str(BUILD_SCRIPT)], check=True, env=env, cwd=ROOT
    )
    return log.read_text()


def test_build_script_isolates_config_and_keeps_operator_cli_plugins(tmp_path: Path) -> None:
    report = _run_build_script(tmp_path, {}, plugins=True)

    operator_plugins = tmp_path / "home" / ".docker" / "cli-plugins"
    assert f"cli_plugins: {operator_plugins}" in report
    # The isolated config carries plugins only: no config.json, so no auths or credential helper.
    assert "entries: cli-plugins" in report
    assert "args: buildx build --load --tag discogs-sql-loader:local ." in report
    assert "docker_host: unix:///fake/docker.sock" in report


def test_build_script_honours_docker_config_for_plugin_directory(tmp_path: Path) -> None:
    custom_config = tmp_path / "custom-docker"
    (custom_config / "cli-plugins").mkdir(parents=True)

    report = _run_build_script(tmp_path, {"DOCKER_CONFIG": str(custom_config)}, plugins=False)

    assert f"cli_plugins: {custom_config / 'cli-plugins'}" in report


def test_build_script_without_operator_plugins_links_nothing(tmp_path: Path) -> None:
    # Linux CI keeps its plugins in system directories, so the isolated config is left as it was.
    report = _run_build_script(tmp_path, {}, plugins=False)

    assert "cli_plugins: none" in report
    assert "entries: \n" in report
    assert "args: buildx build --load --tag discogs-sql-loader:local ." in report
