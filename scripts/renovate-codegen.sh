#!/usr/bin/env bash
# Runs upgraded generator code in a container without credentials, .git or host mounts.
set -euo pipefail

outputs=(
  extension/settingsproviderextension/generated/settingsproto/model.gen.go
  extension/settingsproviderextension/generated/settingsschema/model.gen.go
  go.work.sum
)
builder_image=$(sed -n 's/^FROM --platform=$BUILDPLATFORM \([^ ]*\) AS builder$/\1/p' Dockerfile)
toolchain=$(sed -n 's/^ENV GOTOOLCHAIN=\(go[0-9][0-9.]*\)$/\1/p' Dockerfile)
: "${builder_image:?Dockerfile builder stage not found}" "${toolchain:?Dockerfile GOTOOLCHAIN pin not found}"
name="renovate-codegen-$$"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT

git ls-files -z | tar --null -T - -cf - | timeout 600 docker run -i --name "$name" \
  --cap-drop=ALL --security-opt=no-new-privileges --env "GOTOOLCHAIN=${toolchain}" \
  "${builder_image}" sh -euc '
    mkdir /source && cd /source && tar --no-same-owner -xf -
    go -C extension/settingsproviderextension generate ./generated/settingsproto/... ./generated/settingsschema/...' >&2

# -L copies link targets as regular files, so the container cannot plant symlinks here.
for f in "${outputs[@]}"; do
  docker cp -L "$name:/source/$f" "$f"
done
