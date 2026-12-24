"""Verify that every automation pin in the workflows is the commit its version tag peels to.

A caller pins the shared automation repository as ``@<40 lowercase hex> # vX.Y.Z``. The comment
is what lets Dependabot move the pin release by release, so it is only worth trusting if the SHA
really is the commit that tag names. This script parses the workflows fail-closed, then asks the
automation repository's own refs (never the SHA itself, which would also resolve fork commits)
what the tag peels to.

    verify_automation_pin.py                      parse and verify every pin (needs network)
    verify_automation_pin.py --offline            parse only (shape check, no network)
    verify_automation_pin.py --print-sha NAME     also print the single SHA that NAME is pinned to

Standard library only, so it runs on a stock runner without any setup action.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import NamedTuple


REPOSITORY = "groovemap-music/automation"
REMOTE = f"https://github.com/{REPOSITORY}.git"
ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

PIN_LINE = re.compile(
    r"^[ \t]*(?:-[ \t]+)?uses:[ \t]+"
    r"groovemap-music/automation/\.github/workflows/(?P<name>[A-Za-z0-9_.-]+\.ya?ml)"
    r"@(?P<sha>[0-9a-f]{40}) # (?P<tag>v[0-9]+\.[0-9]+\.[0-9]+)$"
)
# Any `uses` key, however it is written; each must be a plain block-style line.
USES_KEY = re.compile(r"uses[\"']?[ \t]*:", re.IGNORECASE)
PLAIN_USES = re.compile(r"^[ \t]*(?:-[ \t]+)?uses:[ \t]+[A-Za-z0-9./]")
# Characters that can hide or split a reference: controls, NEL, LS, PS, BOM, NBSP-style breaks.
UNSAFE_CHARS = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\x7f\x85\u2028\u2029\ufeff]")
SHA = re.compile(r"[0-9a-f]{40}")


class PinError(Exception):
    """A workflow reference or tag that cannot be trusted."""


class Pin(NamedTuple):
    file: str
    line: int
    name: str
    sha: str
    tag: str


def parse_workflow(label: str, data: bytes) -> list[Pin]:
    """Return the automation pins in one workflow file, or raise PinError."""
    if b"\\" in data:
        raise PinError(f"{label}: backslashes are not allowed in workflow files")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise PinError(f"{label}: not valid UTF-8") from error
    # A CR is only accepted as half of a CRLF line ending.
    if "\r" in text.replace("\r\n", "\n"):
        raise PinError(f"{label}: bare carriage return")
    text = text.replace("\r\n", "\n")
    if UNSAFE_CHARS.search(text):
        raise PinError(f"{label}: control or unicode line-separator character")

    pins: list[Pin] = []
    for number, line in enumerate(text.split("\n"), start=1):
        where = f"{label}:{number}"
        if REPOSITORY in line.lower():
            match = PIN_LINE.match(line)
            if match is None:
                raise PinError(f"{where}: automation reference is not exactly 'uses: <repo>/.github/workflows/<file>@<40 hex> # vX.Y.Z'")
            pins.append(Pin(label, number, match["name"], match["sha"], match["tag"]))
        elif USES_KEY.search(line) and not PLAIN_USES.match(line):
            raise PinError(f"{where}: quoted, flow, anchored or multi-line 'uses' syntax is not allowed")
    return pins


def parse_workflows(directory: Path = WORKFLOWS) -> list[Pin]:
    """Parse every workflow file GitHub would load; fail closed on anything unexpected."""
    pins: list[Pin] = []
    for path in sorted(directory.iterdir()):
        if path.suffix not in {".yml", ".yaml"}:
            continue
        if path.is_symlink() or not path.is_file():
            raise PinError(f"{path.name}: workflow files must be regular files")
        pins.extend(parse_workflow(path.name, path.read_bytes()))
    if not pins:
        raise PinError(f"no {REPOSITORY} pins found in {directory}")
    return pins


def peeled_commit(tag: str, ls_remote_output: str) -> str:
    """Return the commit that ``tag`` names, from ``git ls-remote`` output of that tag's two refs."""
    direct = f"refs/tags/{tag}"
    peeled = f"{direct}^{{}}"
    found: dict[str, str] = {}
    for line in ls_remote_output.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) != 2 or not SHA.fullmatch(parts[0]):
            raise PinError(f"unparseable ls-remote line for {tag}")
        # Patterns match by trailing path, so keep only the exact refs.
        if parts[1] in (direct, peeled):
            if parts[1] in found:
                raise PinError(f"duplicate ls-remote ref {parts[1]}")
            found[parts[1]] = parts[0]
    if not found:
        raise PinError(f"tag {tag} does not exist in {REPOSITORY}")
    # Annotated tag: the peeled line is the commit. Lightweight tag: the direct line is.
    return found.get(peeled) or found[direct]


def check_pin(pin: Pin, ls_remote_output: str) -> None:
    commit = peeled_commit(pin.tag, ls_remote_output)
    if commit != pin.sha:
        raise PinError(f"{pin.file}:{pin.line}: {pin.sha} is not {pin.tag} (that tag is {commit})")


def ls_remote(tag: str) -> str:
    direct = f"refs/tags/{tag}"
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    result = subprocess.run(  # noqa: S603 - fixed argv, tag matched by the strict pin pattern
        ["git", "ls-remote", REMOTE, direct, f"{direct}^{{}}"],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
        env=env,
    )
    if result.returncode != 0:
        raise PinError(f"git ls-remote failed for {tag}: {result.stderr.strip()}")
    return result.stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--offline", action="store_true", help="check the pin shape only; no network")
    parser.add_argument("--print-sha", metavar="NAME", help="print the one SHA the workflow file NAME is pinned to")
    parser.add_argument("--workflows", type=Path, default=WORKFLOWS)
    args = parser.parse_args(argv)
    try:
        pins = parse_workflows(args.workflows)
        if not args.offline:
            cache: dict[str, str] = {}
            for pin in pins:
                if pin.tag not in cache:
                    cache[pin.tag] = ls_remote(pin.tag)
                check_pin(pin, cache[pin.tag])
                print(f"ok {pin.file}:{pin.line} {pin.name} {pin.sha} # {pin.tag}", file=sys.stderr)
        if args.print_sha:
            shas = {pin.sha for pin in pins if pin.name == args.print_sha}
            if len(shas) != 1:
                raise PinError(f"{args.print_sha} must be pinned to exactly one commit, found {len(shas)}")
            print(shas.pop())
    except PinError as error:
        print(f"ERROR automation pin: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
