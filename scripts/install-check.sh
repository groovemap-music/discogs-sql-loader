#!/usr/bin/env bash
set -euo pipefail

bash scripts/prepare-runtime-wheel.sh
uv export --frozen --no-dev --no-emit-project --no-emit-package groovemap-runtime --output-file .build/requirements.txt >/dev/null
loader_tmp="$(mktemp -d)"
trap 'rm -rf "${loader_tmp}"' EXIT

uv venv "${loader_tmp}/venv"
uv pip install --python "${loader_tmp}/venv/bin/python" --require-hashes --requirements .build/requirements.txt
uv pip install --no-deps --no-config --python "${loader_tmp}/venv/bin/python" ".build/runtime/$(basename "$(find .build/runtime -type f -name '*.whl' -print -quit)")[otel,postgres,rabbitmq]"
uv pip install --python "${loader_tmp}/venv/bin/python" --no-deps dist/*.whl
"${loader_tmp}/venv/bin/python" -c 'import tableinator.tableinator; import tableinator.config'
