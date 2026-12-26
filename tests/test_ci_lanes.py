"""Every real-service test lane in the Justfile must be reachable from CI."""

import re
from pathlib import Path


ROOT = Path(__file__).parent.parent
RECIPE_HEADER = re.compile(r"^(?P<name>[A-Za-z0-9_-]+)(?:\s+[^:=\n]*)?:(?!=)(?P<deps>[^\n]*)$", re.MULTILINE)
LANE_NAME = re.compile(r"^test-.+")


def _recipes(justfile: str) -> dict[str, str]:
    """Map each recipe name to its dependency list and body text."""
    headers = list(RECIPE_HEADER.finditer(justfile))
    bodies: dict[str, str] = {}
    for index, header in enumerate(headers):
        end = headers[index + 1].start() if index + 1 < len(headers) else len(justfile)
        bodies[header["name"]] = header["deps"] + "\n" + justfile[header.end() : end]
    return bodies


def _ci_commands() -> str:
    """The workflow text with comment lines removed, so only live commands count."""
    lines = (ROOT / ".github/workflows/ci.yml").read_text().splitlines()
    return "\n".join(line for line in lines if not line.lstrip().startswith("#"))


def _reachable(recipes: dict[str, str], roots: set[str]) -> set[str]:
    seen: set[str] = set()
    pending = list(roots)
    while pending:
        name = pending.pop()
        if name in seen or name not in recipes:
            continue
        seen.add(name)
        body = recipes[name]
        for other in recipes:
            if re.search(rf"\bjust\s+{re.escape(other)}\b", body) or re.search(rf"\bscripts/{re.escape(other)}\.sh\b", body):
                pending.append(other)
        pending.extend(dep for dep in body.split("\n", 1)[0].split() if dep in recipes)
    return seen


def test_every_test_lane_recipe_is_invoked_by_ci() -> None:
    """A `test-*` recipe nothing in CI reaches would silently stop being run."""
    recipes = _recipes((ROOT / "Justfile").read_text())
    lanes = {name for name in recipes if LANE_NAME.match(name)}
    assert {"test-integration", "test-admission-integration", "test-parity"} <= lanes

    invoked = {name for name in recipes if re.search(rf"\bjust\s+{re.escape(name)}\b", _ci_commands())}
    reached = _reachable(recipes, invoked)

    assert lanes - reached == set(), f"Justfile lanes CI never runs: {sorted(lanes - reached)}"


def test_reachability_detects_a_dropped_lane() -> None:
    """The check fails when a lane is no longer reachable from what CI runs."""
    recipes = _recipes("test-integration:\n    bash scripts/test-integration.sh\n\ntest-extra-integration:\n    bash x.sh\n")
    assert _reachable(recipes, {"test-integration"}) == {"test-integration"}
