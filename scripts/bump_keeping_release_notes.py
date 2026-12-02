"""Run the Commitizen bump without losing the hand-written `Unreleased` changelog notes.

Commitizen regenerates everything under `Unreleased` from commit subjects, so whatever was written
there by hand is gone after `cz bump --changelog`. This wrapper reads that section first, runs the
bump, and puts the hand-written notes under the new version heading as one `Release notes`
subsection: the body of any `Release notes` subsection, plus any text that is not under a
Commitizen change-type heading. A change-type section, such as `### Fix`, is dropped only when
Commitizen generated every entry in it again, ignoring line wrapping. If the bump fails, or any
hand-written line would be lost, the changelog is restored and the exit status is nonzero.

Source: groovemap-music/automation, scripts/bump_keeping_release_notes.py. Vendor it unmodified.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tomllib
from collections import Counter
from pathlib import Path
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence


COMMAND = ("cz", "bump", "--version-files-only", "--changelog", "--yes", "--check-consistency")
CHANGELOG = Path("CHANGELOG.md")
CONFIG_FILES = (".cz.toml", "cz.toml", "pyproject.toml")
# What `cz_conventional_commits` titles its change groups.
CHANGE_TYPES = ("BREAKING CHANGE", "Feat", "Fix", "Refactor", "Perf")
NOTES_HEADING = "### Release notes"
HEADING = re.compile(r"(#{1,6})[ \t]+(.*?)[ \t]*$")
VERSION_TITLE = re.compile(r"\[?v?\d+\.\d+")
FENCE = re.compile(r"[ \t]*(`{3,}|~{3,})")
LIST_ITEM = re.compile(r"(?:[-*+]|\d+[.)])[ \t]")
LIST_MARKER = re.compile(r"^(?:[-*+]|\d+[.)])[ \t]+")
SCOPE_PREFIX = re.compile(r"^\*\*[^*]+\*\*:[ \t]*")


def headings(lines: Sequence[str]) -> Iterator[tuple[int, int, str]]:
    """Yield (index, level, title) for each Markdown heading outside fenced code blocks."""
    fence = ""
    for index, line in enumerate(lines):
        marker = FENCE.match(line)
        if fence:
            if marker and marker.group(1).startswith(fence) and not line[marker.end() :].strip():
                fence = ""
        elif marker:
            fence = marker.group(1)
        elif heading := HEADING.match(line):
            yield index, len(heading.group(1)), heading.group(2)


def trim(lines: list[str]) -> list[str]:
    """Drop leading and trailing blank lines."""
    filled = [index for index, line in enumerate(lines) if line.strip()]
    return lines[filled[0] : filled[-1] + 1] if filled else []


def unreleased_body(lines: Sequence[str]) -> tuple[int, list[str]]:
    """Return the `Unreleased` body that precedes the latest version, if any, and its first index."""
    start = None
    stop = len(lines)
    for index, level, title in headings(lines):
        if start is not None and level <= 2:
            stop = index
            break
        if start is None and level == 2:
            if VERSION_TITLE.match(title):
                break
            if "unreleased" in title.lower():
                start = index + 1
    if start is None:
        return 0, []
    while start < stop and not lines[start].strip():
        start += 1
    return start, trim(list(lines[start:stop]))


def change_types(root: Path) -> set[str]:
    """Return the lowercased change-group titles of the Commitizen TOML configuration in `root`."""
    settings: dict = {}
    for name in CONFIG_FILES:
        path = root / name
        if path.is_file():
            settings = tomllib.loads(path.read_text(encoding="utf-8")).get("tool", {}).get("commitizen", {})
            if settings:
                break
    custom = settings.get("customize", {})
    renamed = settings.get("change_type_map") or custom.get("change_type_map") or {}
    ordered = settings.get("change_type_order") or custom.get("change_type_order") or []
    titles = [*renamed.values(), *ordered] if renamed else [*CHANGE_TYPES, *ordered]
    return {title.lower() for title in [*titles, "BREAKING CHANGE"]}


def sections(lines: Sequence[str]) -> list[tuple[str, int, int]]:
    """Split `lines` at level-3 headings into (title, first, end); text before them has no title."""
    starts = [("", 0), *((title, index) for index, level, title in headings(lines) if level == 3)]
    ends = [*(first for _, first in starts[1:]), len(lines)]
    return [(title, first, end) for (title, first), end in zip(starts, ends, strict=True)]


def entries(lines: Sequence[str]) -> Iterator[list[int]]:
    """Yield the line indexes of each entry: a top-level list item or a block, with its wrapped lines."""
    titles = {index for index, _, _ in headings(lines)}
    entry: list[int] = []
    for index, line in enumerate(lines):
        if entry and (not line.strip() or index in titles or LIST_ITEM.match(line)):
            yield entry
            entry = []
        if index in titles:
            yield [index]
        elif line.strip():
            entry.append(index)
    if entry:
        yield entry


def unwrapped(lines: Sequence[str]) -> str:
    """Return the text of an entry as one line, so that wrapping does not matter."""
    return " ".join(" ".join(lines).split())


def entry_key(text: str) -> str:
    """Return the words of an unwrapped entry without its list marker or its `- **scope**:` prefix."""
    text = LIST_MARKER.sub("", text)
    return SCOPE_PREFIX.sub("", text)


def regenerated_entries(version: Sequence[str]) -> dict[str, set[str]]:
    """Map each change-group title of a generated version section to its entries."""
    groups: dict[str, set[str]] = {}
    for title, first, end in sections(version):
        if title:
            body = version[first + 1 : end]
            groups.setdefault(title.lower(), set()).update(unwrapped([body[index] for index in entry]) for entry in entries(body))
    return groups


def release_notes(body: Sequence[str], generated: dict[str, set[str]], types: set[str]) -> tuple[list[str], set[int]]:
    """Shape the hand-written parts of an `Unreleased` body into one `Release notes` subsection.

    Return the subsection and the indexes of the `body` lines that Commitizen generated again. Other
    hand-written level-3 sections move one level down so that they stay inside the notes. Raise
    `ValueError` naming every line under a change-type heading that Commitizen did not generate.
    """
    chunks: list[list[str]] = []
    regenerated: set[int] = set()
    unmatched: list[str] = []
    for title, first, end in sections(body):
        name = title.lower()
        content = list(body[first + 1 if title else first : end])
        if name in types or name in generated:
            for entry in entries(content):
                if unwrapped([content[index] for index in entry]) not in generated.get(name, set()):
                    unmatched.extend(f"  under '### {title}': {content[index]}" for index in entry)
            regenerated.update(range(first, end))
            continue
        if title and name != "release notes":
            titles = {index: level for index, level, _ in headings(content)}
            content = [f"#{line}" if titles.get(index, 6) < 6 else line for index, line in enumerate(content)]
            content = [f"#{body[first]}", *content]
        if trimmed := trim(content):
            chunks.append(trimmed)
    if unmatched:
        raise ValueError(
            f"Commitizen did not generate these lines again; move each one under '{NOTES_HEADING}' "
            "(a heading there must be level 4 or lower):\n" + "\n".join(unmatched)
        )
    # The commit list is Commitizen's job: a hand-written note that restates one of its entries would
    # be published twice. Wrapping and the `- **scope**:` prefix do not count; rewording does.
    generated_keys = {entry_key(text) for texts in generated.values() for text in texts}
    duplicated: list[str] = []
    for chunk in chunks:
        for entry in entries(chunk):
            text = unwrapped([chunk[index] for index in entry])
            if entry_key(text) in generated_keys:
                duplicated.append(f"  {text}")
    if duplicated:
        raise ValueError(
            f"these '{NOTES_HEADING}' lines repeat an entry Commitizen generated for this version; "
            "drop each one, the commit list already publishes it:\n" + "\n".join(duplicated)
        )
    notes = [line for chunk in chunks for line in ("", *chunk)]
    return ([NOTES_HEADING, *notes] if notes else []), regenerated


def lost_lines(before: Sequence[str], after: Sequence[str]) -> list[str]:
    """Return text lines of `before` that `after` no longer has; headings are free to move level."""

    def text(lines: Sequence[str]) -> list[str]:
        titles = {index for index, _, _ in headings(lines)}
        return [line.rstrip() for index, line in enumerate(lines) if index not in titles and line.strip()]

    return list((Counter(text(before)) - Counter(text(after))).elements())


def added_version(old: Sequence[str], new: Sequence[str]) -> tuple[int, int]:
    """Return the (heading, end) indexes of the one version section that the bump added to `new`."""
    known = {old[index] for index, level, _ in headings(old) if level == 2}
    outline = [(index, level, title) for index, level, title in headings(new) if level <= 2]
    added = [index for index, level, title in outline if level == 2 and VERSION_TITLE.match(title) and new[index] not in known]
    if len(added) != 1:
        raise ValueError(f"expected the bump to add one version heading, found {len(added)}")
    return added[0], next((index for index, _, _ in outline if index > added[0]), len(new))


def keep_release_notes(before: str, after: str, types: set[str]) -> str:
    """Return the bumped changelog `after` with the notes written in `before` under the new version."""
    old, new = before.splitlines(), after.splitlines()
    first, body = unreleased_body(old)
    notes: list[str] = []
    regenerated: set[int] = set()
    result = new
    if body:
        heading, end = added_version(old, new)
        notes, dropped = release_notes(body, regenerated_entries(new[heading + 1 : end]), types)
        regenerated = {first + index for index in dropped}
    if notes:
        rest = new[heading + 1 :]
        while rest and not rest[0].strip():
            rest = rest[1:]
        result = [*new[: heading + 1], "", *notes, *([""] if rest else []), *rest]
    # Blank the verified lines instead of removing them, so that fenced code is still read as such.
    kept = ["" if index in regenerated else line for index, line in enumerate(old)]
    if missing := lost_lines(kept, result):
        raise ValueError("the bump would drop these changelog lines:\n" + "\n".join(missing))
    return "\n".join(result) + "\n" if notes else after


def main(command: Sequence[str] = COMMAND, changelog: Path = CHANGELOG) -> int:
    """Run the bump, then restore the hand-written notes; leave the changelog untouched on failure."""
    original = changelog.read_bytes() if changelog.is_file() else None
    result = subprocess.run(command, check=False)  # noqa: S603
    if original is None:
        return result.returncode
    if result.returncode != 0:
        changelog.write_bytes(original)
        return result.returncode
    updated = changelog.read_bytes()
    if updated == original:
        return 0
    try:
        merged = keep_release_notes(original.decode("utf-8"), updated.decode("utf-8"), change_types(changelog.parent))
    except ValueError as error:
        changelog.write_bytes(original)
        sys.stderr.write(f"ERROR {changelog} restored: {error}\nVersion files may already be bumped; revert them before retrying.\n")
        return 1
    changelog.write_bytes(merged.encode("utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
