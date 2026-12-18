#!/usr/bin/env bash
# Builds the sist2 fixtures with the OFFICIAL sist2 image, run on the tree of cmd/cafi-fixtures (seed 42):
#   scan.sist2    output of `sist2 scan`            (layout "scan-index": table document, carries the text)
#   search.sist2  output of `sist2 sqlite-index`    (layout "search-index": table document_index)
# Default output: internal/importer/sist2/testdata (committed, ~350 KB). CI regenerates them into a temporary
# directory and runs the tests against it (CAFI_SIST2_FIXTURE_DIR), so a sist2 or fixture-encoder change is caught.
#   scripts/gen-sist2-fixture.sh [output dir] [sist2 version, default 4.2.3]
# Needs Docker and Go.
set -euo pipefail
repo="$(cd "$(dirname "$0")/.." && pwd)"
out="${1:-$repo/internal/importer/sist2/testdata}"
version="${2:-4.2.3}"
image="sist2app/sist2:${version}-x64-linux"
work="$(mktemp -d)"
trap 'docker run --rm -v "$work:/w:z" alpine chown -R "$(id -u):$(id -g)" /w >/dev/null 2>&1 || true; rm -rf "$work"' EXIT
mkdir -p "$out" "$work/out"

if command -v go >/dev/null; then
  (cd "$repo" && go run ./cmd/cafi-fixtures --out "$work/home" --seed 42 >/dev/null)
else
  docker run --rm --dns 1.1.1.1 -u "$(id -u):$(id -g)" -e HOME=/tmp -e GOCACHE=/tmp/gocache -e GOMODCACHE=/tmp/gomod \
    -v "$repo:/src:z" -v "$work:/w:z" -w /src golang:1.25-bookworm go run ./cmd/cafi-fixtures --out /w/home --seed 42 >/dev/null
fi
# sist2 spawns a worker and needs root in the container. Files are chowned back at exit.
docker run --rm -v "$work/home:/data:ro,z" -v "$work/out:/out:z" "$image" scan \
  --threads 1 --thumbnail-count 0 --checksums --content-size 32768 --name fixtures -o /out/scan.sist2 /data >/dev/null 2>&1
docker run --rm -v "$work/out:/out:z" "$image" sqlite-index /out/scan.sist2 --search-index /out/search.sist2 >/dev/null 2>&1
docker run --rm -v "$work:/w:z" alpine chown -R "$(id -u):$(id -g)" /w
cp "$work/out/scan.sist2" "$work/out/search.sist2" "$out/"
echo "sist2 $version fixtures written to $out" >&2
