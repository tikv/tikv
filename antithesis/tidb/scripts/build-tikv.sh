#!/bin/bash
# Build the Antithesis-instrumented tikv-server from a TiKV source tree.
# usage: scripts/build-tikv.sh <tikv source dir> [log file]
# PLATFORM=linux/arm64 builds a native image for an ARM host, tagged -arm64.
set -uo pipefail
src="$1"
log="${2:-/tmp/tikv-build.log}"
sut="$(cd "$(dirname "$0")/../sut" && pwd)"
platform="${PLATFORM:-linux/amd64}"
tag=v8.5.6
cache=/tikv/target
rustflags=()
if [ "$platform" != linux/amd64 ]; then
  tag="v8.5.6-${platform#linux/}"
  cache="tikv-target-${platform#linux/}-nocov"
  # A local measurement build: no coverage instrumentation, and settings that
  # keep one rustc under the Docker VM's memory.
  rustflags=(--build-arg TIKV_RUSTFLAGS= --build-arg SANCOV_DISABLE=1
    --build-arg TIKV_CODEGEN_UNITS=16 --build-arg TIKV_DEBUG=false)
fi
cd "$src"
docker build --platform "$platform" \
  --build-arg TARGET_CACHE="$cache" \
  ${rustflags[@]+"${rustflags[@]}"} \
  --build-context wrapper="$sut" \
  --build-arg TIKV_GIT_HASH="$(git rev-parse v8.5.6^{commit})" \
  -f "$sut/tikv-build.Dockerfile" \
  -t "tikv-antithesis-build:$tag" \
  --progress=plain . > "$log" 2>&1
status=$?
echo "exit=$status"
grep -n 'error: \|error\[' "$log" | grep -v 'Wno-error' | head -10 | cut -c1-300
tail -25 "$log" | cut -c1-240
exit $status
