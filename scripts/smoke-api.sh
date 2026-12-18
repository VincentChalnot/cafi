#!/usr/bin/env bash
# End-to-end check of the HTTP API with the real images: a PostgreSQL
# (ParadeDB) and cafi-server containers, the cafi-client image scanning the
# generated fixtures, then `curl` against the API (the test of record: curl is
# a first-class client). Also exercises the web token life cycle, including
# revocation, which takes effect within 60 s.
#
# Needs only docker. Builds both images, uses generated fixtures only, and
# removes everything on exit.
#
#   scripts/smoke-api.sh [--skip-revocation]   (revocation waits ~65 s)
set -euo pipefail
cd "$(dirname "$0")/.."

skip_revocation=0
[ "${1:-}" = "--skip-revocation" ] && skip_revocation=1

id="cafi-smoke-$$"
net="$id"
go_image="golang:1.25-bookworm" # also provides curl
secret="smoke-secret-0123456789abcdef-0123456789abcdef"
volumes=("$id-fx" "$id-state")

cleanup() {
  docker rm -f "$id-server" "$id-pg" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
  docker volume rm "${volumes[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
# get <token> <path>: prints "<status> <body>"
get() {
  local token=$1 path=$2 out
  out=$(docker run --rm --network "$net" "$go_image" curl -s -w '\n%{http_code}' -H "Authorization: Bearer $token" "http://$id-server:8080$path")
  echo "$(echo "$out" | tail -n1) $(echo "$out" | head -n -1)"
}
expect() { # expect <status> <substring> <token> <path>
  local want=$1 sub=$2 token=$3 path=$4 got
  got=$(get "$token" "$path")
  [[ "${got%% *}" == "$want" ]] || fail "GET $path: status ${got%% *}, want $want: ${got#* }"
  [[ "$got" == *"$sub"* ]] || fail "GET $path: body lacks '$sub': ${got#* }"
  echo "ok   GET $path -> $want"
}

echo "== building images"
docker build -q --target cafi-client -t "$id-client" . >/dev/null
docker build -q --target cafi-server -t "$id-server" --build-arg VERSION=smoke . >/dev/null

echo "== starting ParadeDB and the server"
docker network create "$net" >/dev/null
docker run -d --name "$id-pg" --network "$net" \
  -e POSTGRES_USER=cafi -e POSTGRES_PASSWORD=cafi -e POSTGRES_DB=cafi paradedb/paradedb:0.22.2-pg18 >/dev/null
for _ in $(seq 1 60); do
  docker exec "$id-pg" pg_isready -U cafi -d cafi >/dev/null 2>&1 && break
  sleep 1
done
sleep 3 # the image restarts PostgreSQL once after its init scripts
docker run -d --name "$id-server" --network "$net" \
  -e DATABASE_URL="postgres://cafi:cafi@$id-pg:5432/cafi?sslmode=disable" \
  -e CAFI_JWT_SECRET="$secret" "$id-server" serve >/dev/null
for _ in $(seq 1 60); do
  docker logs "$id-server" 2>&1 | grep -q "HTTP API listening" && break
  sleep 1
done
docker logs "$id-server" 2>&1 | grep -q "HTTP API listening" || { docker logs "$id-server"; fail "the server did not start"; }

echo "== a server without a signing key refuses to start"
nosecret=$(docker run --rm --network "$net" -e DATABASE_URL="postgres://cafi:cafi@$id-pg:5432/cafi?sslmode=disable" "$id-server" serve 2>&1 || true)
if [[ "$nosecret" == *CAFI_JWT_SECRET* ]]; then
  echo "ok   serve without CAFI_JWT_SECRET fails and names the variable"
else
  fail "serve without CAFI_JWT_SECRET did not complain about it"
fi

docker exec "$id-server" cafi-server user add tester >/dev/null
docker exec "$id-server" cafi-server source add tester home --strategy=remote >/dev/null
machine=$(docker exec "$id-server" cafi-server token add tester t | sed -n 's/^Token: //p')
docker exec "$id-server" cafi-server token add-source tester t home >/dev/null

echo "== scanning the fixtures"
docker volume create "$id-fx" >/dev/null
docker run --rm -v "$PWD:/src:ro" -v "$id-fx:/data" -w /src "$go_image" \
  sh -c 'cp -r /src /tmp/src && cd /tmp/src && go run ./cmd/cafi-fixtures --out /data/home --manifest /tmp/m.json' >/dev/null
docker volume create "$id-state" >/dev/null
client() { docker run --rm --network "$net" -v "$id-state:/var/lib/cafi" -v "$id-fx:/data:ro" "$id-client" "$@"; }
client connect "$id-server:50051" --token "$machine" --no-remote-check >/dev/null
client source add home /data/home >/dev/null
client scan | sed -n '/Scan Summary/,$p'
sleep 5 # folder statistics are computed in the background after the session

echo "== web token"
web=$(docker exec "$id-server" cafi-server webtoken create tester --name smoke --ttl 1d 2>/dev/null) || fail "webtoken create"
docker exec "$id-server" cafi-server webtoken list | grep -q smoke || fail "webtoken list"

expect 200 '"status":"ok"' "" /healthz
expect 200 '"status":"ready"' "" /readyz
expect 401 missing_token "" /api/v1/session
expect 401 invalid_token "garbage" /api/v1/session
expect 401 invalid_token "$machine" /api/v1/session      # a machine token is not a web token
expect 200 '"username":"tester"' "$web" /api/v1/session
expect 200 '"version":"smoke"' "$web" /api/v1/session
expect 400 bad_request "$web" "/api/v1/sources?typo=1"
expect 200 '"code":"home"' "$web" /api/v1/sources
expect 200 '"file_count":255' "$web" "/api/v1/sources/home/folder"
expect 200 '"name":"Téléchargements"' "$web" "/api/v1/sources/home/folder?path=T%C3%A9l%C3%A9chargements"
expect 404 folder_not_found "$web" "/api/v1/sources/home/folder?path=nope"
expect 200 '"paths":255' "$web" /api/v1/stats
# Project detection: the git repository is the topmost project of the monorepo,
# the lone Makefile is a low-confidence project left for review.
expect 200 '"path":"Projets/monorepo-entreprise"' "$web" "/api/v1/projects?type=git"
expect 200 '"subproject_count":3' "$web" "/api/v1/projects?type=git"
expect 200 '"path":"Projets/scripts-utilitaires"' "$web" "/api/v1/projects?review=true"
expect 422 invalid_query "$web" "/api/v1/projects?order=colour"

search=$(docker run --rm --network "$net" "$go_image" curl -s -H "Authorization: Bearer $web" -H 'Content-Type: application/json' \
  -d '{"q":"facture edf","facets":["mime_type"],"limit":3}' "http://$id-server:8080/api/v1/search")
[[ "$search" == *'"mode_used":"filename"'* && "$search" == *'facture-edf-2021'* && "$search" == *'application/pdf'* ]] || fail "search: $search"
echo "ok   POST /api/v1/search facture edf"
sem=$(docker run --rm --network "$net" "$go_image" curl -s -H "Authorization: Bearer $web" -d '{"mode":"semantic"}' "http://$id-server:8080/api/v1/search")
[[ "$sem" == *mode_unavailable* ]] || fail "semantic mode: $sem"
echo "ok   POST /api/v1/search mode=semantic -> mode_unavailable"

if [ "$skip_revocation" = 0 ]; then
  echo "== revocation (waits up to 65 s)"
  docker exec "$id-server" cafi-server webtoken revoke tester smoke >/dev/null
  for i in $(seq 1 65); do
    got=$(get "$web" /api/v1/session)
    if [[ "${got%% *}" == 401 ]]; then echo "ok   revoked token rejected after ${i}s"; break; fi
    [ "$i" = 65 ] && fail "revoked token still accepted after 65 s"
    sleep 1
  done
fi
echo "OK: API smoke test passed"
