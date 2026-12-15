#!/usr/bin/env bash
# Verifies, with real containers, that the client state can move to another
# machine: copy the state volume to a fresh container that sees the same
# source path with the same content, and the next scan must hash and send
# nothing. (internal tests: cmd/cafi-client/migration_test.go covers the same
# contract without Docker.)
#
# Needs only docker. Builds the cafi-client and cafi-server images, starts a
# throwaway PostgreSQL + server on a private network, and removes everything
# on exit. Works on generated fixtures only: it never touches real data.
#
#   scripts/verify-client-migration.sh
set -euo pipefail
cd "$(dirname "$0")/.."

id="cafi-migcheck-$$"
net="$id"
go_image="golang:1.25-bookworm"
volumes=("$id-fx-a" "$id-fx-b" "$id-state-a" "$id-state-b")

cleanup() {
  docker rm -f "$id-server" "$id-pg" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
  docker volume rm "${volumes[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "== building images"
docker build -q --target cafi-client -t "$id-client" . >/dev/null
docker build -q --target cafi-server -t "$id-server" . >/dev/null

echo "== starting PostgreSQL and the server"
docker network create "$net" >/dev/null
docker run -d --name "$id-pg" --network "$net" \
  -e POSTGRES_USER=cafi -e POSTGRES_PASSWORD=cafi -e POSTGRES_DB=cafi paradedb/paradedb:0.22.2-pg18 >/dev/null
for _ in $(seq 1 30); do
  docker exec "$id-pg" pg_isready -U cafi -d cafi >/dev/null 2>&1 && break
  sleep 1
done
docker run -d --name "$id-server" --network "$net" \
  -e DATABASE_URL="postgres://cafi:cafi@$id-pg:5432/cafi?sslmode=disable" \
  -e CAFI_JWT_SECRET="migration-check-secret-0123456789abcdef" "$id-server" serve >/dev/null
for _ in $(seq 1 30); do
  docker logs "$id-server" 2>&1 | grep -q "listening on" && break
  sleep 1
done
docker exec "$id-server" cafi-server user add tester >/dev/null
docker exec "$id-server" cafi-server source add tester home --strategy=remote >/dev/null
token=$(docker exec "$id-server" cafi-server token add tester t | sed -n 's/^Token: //p')
docker exec "$id-server" cafi-server token add-source tester t home >/dev/null

echo "== generating fixtures"
docker volume create "$id-fx-a" >/dev/null
docker run --rm -v "$PWD:/src:ro" -v "$id-fx-a:/data" -w /src "$go_image" \
  sh -c 'cp -r /src /tmp/src && cd /tmp/src && go run ./cmd/cafi-fixtures --out /data/home --manifest /tmp/manifest.json' >/dev/null

# The source lives at the same path (/data/home) in both containers.
run_client() {
  local state=$1 fx=$2; shift 2
  docker run --rm --network "$net" -v "$state:/var/lib/cafi" -v "$fx:/data:ro" "$id-client" "$@"
}

echo "== machine A: first scan"
docker volume create "$id-state-a" >/dev/null
run_client "$id-state-a" "$id-fx-a" connect "$id-server:50051" --token "$token" --no-remote-check >/dev/null
run_client "$id-state-a" "$id-fx-a" source add home /data/home >/dev/null
first=$(run_client "$id-state-a" "$id-fx-a" scan)
echo "$first" | sed -n '/Scan Summary/,$p'
files=$(echo "$first" | sed -n 's/^Total files: *//p')

echo "== moving the state and the tree to machine B"
docker volume create "$id-state-b" >/dev/null
docker volume create "$id-fx-b" >/dev/null
docker run --rm --entrypoint sh -v "$id-state-a:/from:ro" -v "$id-state-b:/to" "$id-client" -c 'cp -a /from/. /to/'
docker run --rm --entrypoint sh -v "$id-fx-a:/from:ro" -v "$id-fx-b:/to" "$id-client" -c 'cp -a /from/. /to/'

echo "== machine B: scan must send nothing"
second=$(run_client "$id-state-b" "$id-fx-b" scan)
echo "$second" | sed -n '/Scan Summary/,$p'
total=$(echo "$second" | sed -n 's/^Total files: *//p')
cand=$(echo "$second" | sed -n 's/^Candidates: *//p')
del=$(echo "$second" | sed -n 's/^Deleted: *//p')
if [ "$total" = "$files" ] && [ "$cand" = "0" ] && [ "$del" = "0" ]; then
  echo "OK: $total files seen, 0 candidates, 0 deletions after the move"
else
  echo "FAIL: total=$total (want $files) candidates=$cand deleted=$del" >&2
  exit 1
fi
