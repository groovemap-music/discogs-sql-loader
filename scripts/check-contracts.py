"""Verify promoted contracts, generated binding, and immutable dependency pins."""

import json
import tomllib
from hashlib import sha256
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def digest(path: Path) -> str:
    """Return the hexadecimal SHA-256 digest for a file."""
    return sha256(path.read_bytes()).hexdigest()


catalog_source = json.loads((ROOT / "contracts/catalog-events/v1/source.json").read_text())
persistence_source = json.loads((ROOT / "contracts/persistence/v1/source.json").read_text())
compatibility = json.loads((ROOT / "contracts/persistence/v1/compatibility.json").read_text())
runtime_source = json.loads((ROOT / "contracts/runtime/v1/source.json").read_text())
with (ROOT / "pyproject.toml").open("rb") as source:
    pyproject = tomllib.load(source)

assert digest(ROOT / "contracts/catalog-events/v1/contract.json") == catalog_source["contract_sha256"]
assert digest(ROOT / "tableinator/catalog_contract.py") == catalog_source["binding_sha256"]
assert digest(ROOT / "contracts/persistence/v1/compatibility.json") == persistence_source["contract_sha256"]
assert compatibility["contract"] == "groovemap.persistence"
assert compatibility["version"] == 1
assert "property_graph" not in compatibility["graph_schema"]
assert compatibility["application_runtime"]["tested_version"] == "0.1.0"
runtime_dependency = pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]
runtime_requirements = [line for line in pyproject["project"]["dependencies"] if line.startswith("groovemap-runtime")]
assert len(runtime_requirements) == 1
runtime_required_version = runtime_requirements[0].rsplit("==", 1)[1]
assert runtime_source["package"] == "groovemap-runtime"
# The vendored persistence contract records the runtime its producer tested; this loader pins its own.
assert runtime_source["version"] == runtime_required_version
assert runtime_dependency["rev"] == runtime_source["source_commit"]

# The persistence contract describes one revision of `database-schema`, and the dev pin is
# the initializer the integration suite applies. If those two drift, the suite asserts the
# loader against a schema the vendored contract does not describe — which is how a probe
# can pass in CI against a relation the promoted contract never declared.
schema_dependency = pyproject["tool"]["uv"]["sources"]["groovemap-database-schema"]
assert schema_dependency["rev"] == persistence_source["producer_commit"]
