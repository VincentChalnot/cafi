#!/usr/bin/env bash
# Runs the content extraction acceptance tests (TestContentIsExtractedFromTheFixtures
# and friends) against the REAL extraction toolchain: poppler, OCRmyPDF/Tesseract,
# pdf2md, exiftool, ffprobe, magika. It builds the reference toolchain image,
# compiles the test binaries in a Go container, and runs them inside the
# toolchain image against a throwaway ParadeDB. Needs only docker; never mounts
# the Docker socket.
#
#   scripts/test-toolchain.sh [go test -run pattern]    (default: Content|Pull)
#   TOOLCHAIN_IMAGE=my-image scripts/test-toolchain.sh  (skip the build)
set -euo pipefail
cd "$(dirname "$0")/.."

pattern=${1:-Content|Pull}
id="cafi-toolchain-test-$$"
go_image="golang:1.25-bookworm"
image=${TOOLCHAIN_IMAGE:-}
out=$(mktemp -d)

cleanup() {
  docker rm -f "$id-pg" >/dev/null 2>&1 || true
  docker network rm "$id" >/dev/null 2>&1 || true
  docker volume rm "$id-gocache" >/dev/null 2>&1 || true
  rm -rf "$out"
}
trap cleanup EXIT

if [ -z "$image" ]; then
  echo "== building the toolchain image"
  docker build -q --target cafi-server -t "$id-base" . >/dev/null
  docker build -q --build-arg BASE_IMAGE="$id-base" -t "$id-toolchain" -f images/toolchain/Dockerfile . >/dev/null
  image="$id-toolchain"
  trap 'cleanup; docker rmi "$id-toolchain" "$id-base" >/dev/null 2>&1 || true' EXIT
fi

echo "== compiling the tests"
docker volume create "$id-gocache" >/dev/null
docker run --rm -v "$PWD:/src:z" -v "$out:/out:z" -v "$id-gocache:/root/.cache" -w /src -e CGO_ENABLED=1 "$go_image" \
  sh -c 'go test -c -o /out/client.test ./cmd/cafi-client'
chmod -R a+rx "$out"

echo "== starting ParadeDB"
docker network create "$id" >/dev/null
docker run -d --name "$id-pg" --network "$id" -e POSTGRES_USER=cafi -e POSTGRES_PASSWORD=cafi -e POSTGRES_DB=cafi_test \
  paradedb/paradedb:0.22.2-pg18 >/dev/null
for _ in $(seq 1 60); do docker exec "$id-pg" pg_isready -U cafi -d cafi_test >/dev/null 2>&1 && break; sleep 1; done
sleep 4 # the image restarts PostgreSQL once after its init scripts

echo "== tools in the image"
docker run --rm "$image" sh -c 'for t in pdftotext pdf2md ocrmypdf tesseract exiftool ffprobe magika; do printf "%-10s " $t; command -v $t || echo MISSING; done'

echo "== running: -run $pattern"
run() { # run <dir> <binary>
  docker run --rm -u "$(id -u):$(id -g)" --network "$id" -e HOME=/tmp -e TMPDIR=/tmp \
    -e DATABASE_URL="postgres://cafi:cafi@$id-pg:5432/cafi_test?sslmode=disable" \
    -v "$PWD:/src:ro,z" -v "$out:/tbin:ro,z" -w "/src/$1" "$image" "/tbin/$2" -test.run "$pattern" -test.v
}
run cmd/cafi-client client.test
echo "OK: the extraction tests passed against the real toolchain"
