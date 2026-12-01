#!/usr/bin/env bash
set -euo pipefail

# The build runs under an empty Docker config so the operator's credentials (auths, credential
# helper) never reach it. Docker finds CLI plugins such as buildx only in <config>/cli-plugins
# and the system directories, so the empty config gets a link to the operator's plugin directory.
# A link carries plugins only, never credentials. Without it, `docker buildx` is unknown and
# `docker build` silently falls back to the legacy builder, which cannot cross-build.
operator_config="${DOCKER_CONFIG:-${HOME}/.docker}"
docker_config="$(mktemp -d)"
trap 'rm -rf "${docker_config}"' EXIT
if [ -d "${operator_config}/cli-plugins" ]; then
    ln -s "${operator_config}/cli-plugins" "${docker_config}/cli-plugins"
fi

active_context="$(docker context ls --format '{{if .Current}}{{.Name}}{{end}}' | sed -n '1p')"
docker_host="$(docker context inspect "${active_context}" --format '{{.Endpoints.docker.Host}}')"

DOCKER_HOST="${docker_host}" docker --config "${docker_config}" buildx build --load --tag discogs-sql-loader:local .
