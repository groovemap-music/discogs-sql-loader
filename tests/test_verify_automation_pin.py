"""The automation pin verifier, run on recorded `git ls-remote` output and without a network."""

from __future__ import annotations

import pytest

from scripts import verify_automation_pin as vap


SHA = "8e00573c94eac5e4f9a5cad6b989b51f6572fde5"
TAG_OBJECT = "1127a8f8a7e9a9202bbe69aed94aa52ffb01795a"
OTHER = "233a6a1d2c29f8c8fe6a7c36b19dc385936a044c"
USES = "uses: groovemap-music/automation/.github/workflows/reusable-ci.yml"
GOOD = f"{USES}@{SHA} # v0.1.0"

ANNOTATED = f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0^{{}}\n"
LIGHTWEIGHT = f"{SHA}\trefs/tags/v0.1.0\n"


def workflow(line: str) -> bytes:
    return f"jobs:\n  required:\n    {line}\n    with:\n      x: y\n".encode()


def test_parses_a_pin_with_its_release_comment() -> None:
    pins = vap.parse_workflow("ci.yml", workflow(GOOD))
    assert [(p.name, p.sha, p.tag, p.line) for p in pins] == [("reusable-ci.yml", SHA, "v0.1.0", 3)]


def test_accepts_list_item_form_and_crlf_endings() -> None:
    assert vap.parse_workflow("ci.yml", f"steps:\n  - {GOOD}\n".replace("\n", "\r\n").encode())


def test_annotated_tag_matches_the_peeled_commit() -> None:
    pin = vap.parse_workflow("ci.yml", workflow(GOOD))[0]
    vap.check_pin(pin, ANNOTATED)


def test_lightweight_tag_matches_its_direct_commit() -> None:
    pin = vap.parse_workflow("ci.yml", workflow(GOOD))[0]
    vap.check_pin(pin, LIGHTWEIGHT)


def test_annotated_tag_object_is_not_the_commit() -> None:
    pin = vap.parse_workflow("ci.yml", workflow(f"{USES}@{TAG_OBJECT} # v0.1.0"))[0]
    with pytest.raises(vap.PinError, match=r"is not v0\.1\.0"):
        vap.check_pin(pin, ANNOTATED)


def test_mismatched_sha_fails() -> None:
    pin = vap.parse_workflow("ci.yml", workflow(f"{USES}@{OTHER} # v0.1.0"))[0]
    with pytest.raises(vap.PinError, match=r"is not v0\.1\.0"):
        vap.check_pin(pin, ANNOTATED)


def test_missing_tag_fails() -> None:
    pin = vap.parse_workflow("ci.yml", workflow(GOOD))[0]
    with pytest.raises(vap.PinError, match="does not exist"):
        vap.check_pin(pin, "")


def test_lookalike_refs_from_the_pattern_match_are_ignored() -> None:
    pin = vap.parse_workflow("ci.yml", workflow(GOOD))[0]
    with pytest.raises(vap.PinError, match="does not exist"):
        vap.check_pin(pin, f"{SHA}\trefs/tags/fork/refs/tags/v0.1.0^{{}}\n")


def test_duplicate_or_garbled_ls_remote_output_fails() -> None:
    with pytest.raises(vap.PinError):
        vap.peeled_commit("v0.1.0", LIGHTWEIGHT + LIGHTWEIGHT)
    with pytest.raises(vap.PinError):
        vap.peeled_commit("v0.1.0", "nonsense\n")


@pytest.mark.parametrize(
    "line",
    [
        f"{USES}@{SHA}",
        f"{USES}@{SHA}  # v0.1.0",
        f"{USES}@{SHA} #v0.1.0",
        f"{USES}@{SHA} # 0.1.0",
        f"{USES}@{SHA} # v0.1",
        f"{USES}@{SHA} # v0.1.0 ",
        f"{USES}@{SHA} # v0.1.0 extra",
        f"{USES}@{SHA[:-1]} # v0.1.0",
        f"{USES}@{SHA.upper()} # v0.1.0",
        f"{USES}@main # v0.1.0",
        f"uses:  groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA}\t# v0.1.0",
        f"uses: GrooveMap-Music/Automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        f"# {GOOD}",
        f"name: groovemap-music/automation {SHA}",
        f'"uses": groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0',
        f'uses: "groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA}" # v0.1.0',
        f"uses: 'groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA}' # v0.1.0",
        f"{{uses: groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0}}",
        f"- {{name: x, uses: groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA}}}",
        f"uses: &pin groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        "uses: *pin",
        "uses: &pin",
        "uses:",
        'uses: "x"',
        "{uses: x}",
        f"? uses\n    : groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        f"groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
    ],
)
def test_anything_not_exactly_the_pin_shape_is_rejected(line: str) -> None:
    with pytest.raises(vap.PinError):
        vap.parse_workflow("ci.yml", workflow(line))


@pytest.mark.parametrize(
    "data",
    [
        b"a: \\x67roovemap\n",
        f"run: |\n  echo \\\n  {GOOD}\n".encode(),
        f"name: a\r{GOOD}\n".encode(),
        f"name: a\r\r\n{GOOD}\n".encode(),
        f"name: a\x85{GOOD}\n".encode(),
        f"name: a\u2028{GOOD}\n".encode(),
        f"name: a\x00{GOOD}\n".encode(),
        b"\xff\xfe",
    ],
)
def test_escapes_and_line_breaks_that_can_hide_a_reference_are_rejected(data: bytes) -> None:
    with pytest.raises(vap.PinError):
        vap.parse_workflow("ci.yml", data)


def test_tab_before_the_key_is_still_matched_not_skipped() -> None:
    assert vap.parse_workflow("ci.yml", f"jobs:\n\t{GOOD}\n".encode())
    with pytest.raises(vap.PinError):
        vap.parse_workflow("ci.yml", f"jobs:\n\tuses:\t{USES[6:]}@{SHA}\t# v0.1.0\n".encode())


def test_block_scalar_bodies_cannot_hide_a_bad_reference() -> None:
    body = f"run: |2\n    text\n  {USES}@{OTHER}\n"
    with pytest.raises(vap.PinError):
        vap.parse_workflow("ci.yml", body.encode())
    # A dedented uses line right after a block is read like any other line.
    with pytest.raises(vap.PinError):
        vap.parse_workflow("ci.yml", f"run: >-\n  text\n{USES}@{OTHER}\n".encode())


def test_repository_workflows_pass_the_offline_shape_check() -> None:
    pins = vap.parse_workflows()
    assert {pin.name for pin in pins} == {"reusable-ci.yml", "reusable-release.yml"}
    assert all(len(pin.sha) == 40 and pin.tag.startswith("v") for pin in pins)


def test_a_directory_without_pins_fails(tmp_path) -> None:  # type: ignore[no-untyped-def]
    (tmp_path / "x.yml").write_text("name: x\n")
    with pytest.raises(vap.PinError, match="no groovemap-music/automation pins"):
        vap.parse_workflows(tmp_path)
