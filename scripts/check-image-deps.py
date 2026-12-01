"""Check that a built image holds exactly the runtime distributions that uv.lock pins.

The expected set is walked from uv.lock, starting at the dependencies and extras that
pyproject.toml declares. It does not reuse the Dockerfile's export command, so a wrong
export flag fails this check instead of agreeing with itself. Markers are evaluated
against the image's own interpreter.

Usage: check-image-deps.py IMAGE [--lock PATH]
"""

import argparse
import json
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

from packaging.markers import Marker
from packaging.requirements import Requirement


ROOT = Path(__file__).resolve().parents[1]

# Runs in the image, so it uses the standard library only.
PROBE = """
import json, os, platform, sys
from importlib import metadata

version = platform.python_version()
print(json.dumps({
    "environment": {
        "implementation_name": sys.implementation.name,
        "implementation_version": version,
        "os_name": os.name,
        "platform_machine": platform.machine(),
        "platform_python_implementation": platform.python_implementation(),
        "platform_release": platform.release(),
        "platform_system": platform.system(),
        "platform_version": platform.version(),
        "python_full_version": version,
        "python_version": ".".join(platform.python_version_tuple()[:2]),
        "sys_platform": sys.platform,
    },
    "installed": [[dist.metadata["Name"], dist.version] for dist in metadata.distributions()],
}))
"""


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def applies(marker: str | None, environment: dict[str, str]) -> bool:
    return marker is None or Marker(marker).evaluate({**environment, "extra": ""})


def expected_distributions(pyproject: dict[str, Any], lock: dict[str, Any], environment: dict[str, str]) -> dict[str, str]:
    """Return the name and version of every distribution the runtime image must hold."""
    packages: dict[str, dict[str, Any]] = {}
    for package in lock["package"]:
        name = normalize(package["name"])
        if name in packages:
            raise ValueError(f"uv.lock holds more than one entry for {name}; this check cannot choose between them")
        packages[name] = package

    project = normalize(pyproject["project"]["name"])
    expected = {project: packages[project]["version"]}
    pending: list[tuple[str, str | None]] = []
    for line in pyproject["project"]["dependencies"]:
        requirement = Requirement(line)
        if applies(str(requirement.marker) if requirement.marker else None, environment):
            pending.extend((normalize(requirement.name), extra) for extra in (None, *sorted(requirement.extras)))

    seen: set[tuple[str, str | None]] = set()
    while pending:
        name, extra = pending.pop()
        if (name, extra) in seen:
            continue
        seen.add((name, extra))
        package = packages[name]
        expected[name] = package["version"]
        dependencies = package.get("dependencies", []) if extra is None else package["optional-dependencies"][extra]
        for dependency in dependencies:
            if applies(dependency.get("marker"), environment):
                pending.extend((normalize(dependency["name"]), wanted) for wanted in (None, *dependency.get("extra", [])))
    return expected


def compare(expected: dict[str, str], installed: list[list[str]]) -> list[str]:
    """Describe every difference between the locked set and the installed distributions."""
    errors: list[str] = []
    found: dict[str, str] = {}
    for raw_name, version in installed:
        name = normalize(raw_name)
        if name in found:
            errors.append(f"installed more than once: {name} ({found[name]} and {version})")
        found[name] = version
    for name, version in sorted(expected.items()):
        if name not in found:
            errors.append(f"locked distribution not installed: {name}=={version}")
        elif found[name] != version:
            errors.append(f"{name}: installed {found[name]} but uv.lock pins {version}")
    errors.extend(f"installed distribution outside the locked runtime set: {name}=={found[name]}" for name in sorted(set(found) - set(expected)))
    return errors


def probe_image(image: str) -> dict[str, Any]:
    docker = shutil.which("docker")
    if docker is None:
        raise SystemExit("docker is required to inspect the image")
    result = subprocess.run(  # noqa: S603 - fixed argv apart from the operator-supplied image tag
        [docker, "run", "--rm", "--network", "none", "--entrypoint", "/app/.venv/bin/python", image, "-c", PROBE],
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    report: dict[str, Any] = json.loads(result.stdout)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("--lock", type=Path, default=ROOT / "uv.lock")
    args = parser.parse_args()

    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    lock = tomllib.loads(args.lock.read_text())
    report = probe_image(args.image)
    expected = expected_distributions(pyproject, lock, report["environment"])
    errors = compare(expected, report["installed"])
    for error in errors:
        print(f"FAIL {error}", file=sys.stderr)
    if errors:
        return 1
    platform = f"{report['environment']['sys_platform']}/{report['environment']['platform_machine']}"
    print(f"OK {args.image} ({platform}) holds exactly the {len(expected)} distributions uv.lock pins for the runtime")
    return 0


if __name__ == "__main__":
    sys.exit(main())
