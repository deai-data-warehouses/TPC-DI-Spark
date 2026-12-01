#!/usr/bin/env bash
# Generate TPC-DI source data with DIGen inside a Java 8 container.
# Usage: docker/digen/generate.sh <scale_factor> [extra DIGen options]
#   e.g. docker/digen/generate.sh 10
#        docker/digen/generate.sh 100 -jvm "-Xmx8g"
# Output: ./data/sf_<scale_factor>
set -euo pipefail

if [[ $# -lt 1 || ! "$1" =~ ^[0-9]+$ || "$1" -lt 3 ]]; then
  echo "Usage: $0 <scale_factor (>= 3)> [extra DIGen options]" >&2
  exit 1
fi
SF="$1"; shift

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
IMAGE="tpc-di-digen:java8"
OUT="$ROOT/data/sf_$SF"

if [[ -n "$(ls -A "$OUT" 2>/dev/null)" ]]; then
  echo "Output directory $OUT is not empty; remove it first to regenerate." >&2
  exit 1
fi

docker build -q -t "$IMAGE" "$ROOT/docker/digen" >/dev/null
mkdir -p "$OUT"

# -t: PDGF runs an interactive shell and aborts when stdin hits EOF; a TTY keeps
#     stdin open. (The EULA is pre-accepted via IS_EULA_ACCEPTED in
#     Tools/PDGF/Constants.properties, so no input is needed.)
# Tools/PDGF is also mounted as lowercase "pdgf", which is what DIGen looks for
# (Linux paths are case-sensitive).
docker run --rm -t \
  --user "$(id -u):$(id -g)" \
  -v "$ROOT/Tools:/digen" \
  -v "$ROOT/Tools/PDGF:/digen/pdgf" \
  -v "$OUT:/data" \
  "$IMAGE" -sf "$SF" "$@"
