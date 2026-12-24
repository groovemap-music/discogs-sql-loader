"""Static contracts for immutable, fail-closed repository automation."""

import re
import shutil
import subprocess
from pathlib import Path

from scripts import verify_automation_pin


ROOT = Path(__file__).parent.parent
PYTHON_LIBRARIES_REVISION = "a81314453ac6d72870d415567d0fac330e5a9278"

# Shared capabilities from automation docs/justfile-contract.md, the set the provider validator
# accepts without a declaration.
SHARED_RECIPES = {
    "audit",
    "build",
    "bump",
    "bump-preview",
    "check",
    "coverage",
    "default",
    "format",
    "format-check",
    "image",
    "install-check",
    "license-check",
    "lint",
    "release-dry-run",
    "secret-scan",
    "setup",
    "test",
    "typecheck",
}
# Recipes beyond the shared vocabulary, declared per automation docs/justfile-contract.md
# ("Repository-specific extensions"). Extensions stay local to this repository.
REPOSITORY_EXTENSIONS = {
    "benchmark-first-load",
    "benchmark-poison",
    "benchmark-write-path",
    "contract-check",
    "docs-check",
    "hygiene",
    "local-publish-sample",
    "local-schema",
    "prepare-runtime-wheel",
    "source-check",
    "test-admission-integration",
    "test-consumer-recovery",
    "test-integration",
    "test-parity",
}


def test_justfile_exposes_only_shared_capabilities_and_declared_extensions() -> None:
    just_executable = shutil.which("just")
    assert just_executable is not None, "just must be installed to list the Justfile recipes"
    summary = subprocess.run(  # noqa: S603 - fixed argv; the executable is resolved from the PATH
        [just_executable, "--summary"], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout
    recipes = set(summary.split())

    assert not SHARED_RECIPES & REPOSITORY_EXTENSIONS
    assert recipes == SHARED_RECIPES | REPOSITORY_EXTENSIONS
    justfile = (ROOT / "Justfile").read_text()
    assert "hygiene *args:" in justfile
    assert "just hygiene --fetch" in justfile.split("\nsetup:\n", 1)[1].split("\n\n", 1)[0]
    assert '(hygiene "--base" "origin/main")' in justfile.split("\nsource-check:", 1)[1].split("\n", 1)[0]


def test_reusable_workflows_are_pinned_to_a_commit_and_its_release_tag() -> None:
    expected = {"ci.yml": "reusable-ci.yml", "release.yml": "reusable-release.yml"}
    for name, reusable_name in expected.items():
        workflow = (ROOT / ".github" / "workflows" / name).read_text()
        pins = verify_automation_pin.parse_workflow(name, workflow.encode())
        assert [pin.name for pin in pins] == [reusable_name]
        assert "groovemap-music/.github/" not in workflow
        assert "secrets: inherit" not in workflow


def test_dependabot_pull_requests_run_the_ordinary_required_ci_graph() -> None:
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    assert "pull_request:" in workflow
    assert "schedule:" in workflow
    assert "workflow_dispatch:" in workflow
    jobs = workflow.split("jobs:\n", 1)[1]
    assert re.findall(r"^  ([a-zA-Z0-9_-]+):\s*$", jobs, re.MULTILINE) == ["required", "automation-pin", "parity"]
    assert "jobs:\n  required:" in workflow
    assert "github.actor" not in workflow.lower()
    assert "dependabot" not in workflow.lower()
    assert "fallback-command" not in workflow
    assert "if:" not in workflow.lower()

    for fragment in (
        "language: python",
        "setup-command: just setup",
        "check-command: just check",
        "coverage-command: just coverage",
        "audit-command: just audit",
        "license-command: just license-check",
        "secret-scan-command: just secret-scan",
        "package-command: just build",
        "install-command: just install-check",
        "image-command: just image",
        "integration-command: just test-integration",
        "coverage-files: coverage.xml",
        "upload-codecov: true",
        "CODECOV_TOKEN: ${{ secrets.CODECOV_TOKEN }}",
    ):
        assert fragment in workflow

    for marker in (
        "requires-private-library",
        "private-library-client-id",
        "private-library-revision",
        "private_library_private_key",
        "groovemap_ci_app_client_id",
        "groovemap_ci_app_private_key",
    ):
        assert marker not in workflow.lower()

    pin_job = jobs.split("\n  automation-pin:\n", 1)[1].split("\n  parity:\n", 1)[0]
    assert "name: Automation pin" in pin_job
    assert "runs-on: ubuntu-24.04" in pin_job
    assert "permissions:\n      contents: read\n" in pin_job
    assert "persist-credentials: false" in pin_job
    assert "secrets" not in pin_job
    assert "setup-command" not in pin_job
    assert "check-command" not in pin_job
    assert re.findall(r"uses: (\S+)", pin_job) == ["actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"]
    assert "run: python3 -I -B scripts/verify_automation_pin.py" in pin_job

    parity = jobs.split("\n  parity:\n", 1)[1]
    assert "run: just test-parity" in parity
    assert "continue-on-error" not in parity
    assert "retry" not in parity.lower()
    assert re.findall(r"uses: (\S+)", parity) and all(re.fullmatch(r"[^@\s]+@[0-9a-f]{40}", use) for use in re.findall(r"uses: (\S+)", parity))

    pyproject = (ROOT / "pyproject.toml").read_text()
    assert "https://github.com/groovemap-music/python-libraries.git" in pyproject
    assert PYTHON_LIBRARIES_REVISION in pyproject


def test_release_is_tag_only_attested_and_repository_named() -> None:
    workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text()

    assert re.search(r'on:\s*\n  push:\s*\n    tags: \["v\*"\]', workflow)
    assert "workflow_dispatch:" not in workflow
    assert "schedule:" not in workflow
    assert "branches:" not in workflow
    assert "attestations: write" in workflow
    assert "id-token: write" in workflow
    assert "packages: write" in workflow
    assert "repository-name: discogs-sql-loader" in workflow
    assert "release-command: just release-dry-run" in workflow
    assert "publish-image: true" in workflow
    assert re.findall(r"^\s+platforms: (.+)$", workflow, re.MULTILINE) == ["linux/amd64,linux/arm64"]
    assert "prepare-image-command: just prepare-runtime-wheel" in workflow
    assert "latest" not in workflow.lower()
    for marker in (
        "requires-private-library",
        "private-library-client-id",
        "private-library-revision",
        "private_library_private_key",
        "groovemap_ci_app_client_id",
        "groovemap_ci_app_private_key",
    ):
        assert marker not in workflow.lower()


def test_required_regression_suites_remain_in_the_full_gate() -> None:
    expected_tests = {
        "tests/test_shutdown_delivery_churn.py": (
            "test_shutdown_guard_leaves_repeated_deliveries_unsettled",
            "test_shutdown_cancels_every_consumer_before_connection_close",
        ),
        "tests/test_file_completion.py": (
            "test_file_complete_flushes_marks_and_acknowledges",
            "test_failed_drain_requeues_marker_without_marking_complete",
        ),
        "tests/test_batch_performance.py": (
            "test_batch_size_500_processes_1000_records_with_two_writes",
            "test_mocked_throughput_remains_above_500_records_per_second",
        ),
        "tests/test_batch_processor.py": (
            "test_cancellation_restores_the_unsettled_batch_in_order",
            "test_transient_retry_never_charges_poison_or_nacks",
        ),
    }
    for relative_path, test_names in expected_tests.items():
        source = (ROOT / relative_path).read_text()
        for test_name in test_names:
            assert f"def {test_name}(" in source


def test_no_renovate_or_legacy_claude_workflow_exists() -> None:
    repository_paths = [path.relative_to(ROOT).as_posix().lower() for path in ROOT.rglob("*") if path.is_file()]
    assert not any("renovate" in path for path in repository_paths)
    assert not any(path.startswith(".github/workflows/claude") for path in repository_paths)
