#!/bin/bash
# Verify that the server does not accept connections from other hosts unless the access is protected. Without a
# password it listens only on the loopback interface: another container gets `Connection refused` on every port,
# not an authentication error, while a client inside the container connects.
# It is checked for every way to end up without a password: no `CLICKHOUSE_*` user settings, a user from
# `CLICKHOUSE_USER` without `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` without a password,
# a mounted `users.d` file that changes only other properties of `default`, and a mounted file that defines `default`
# without a password again, after the user created from `CLICKHOUSE_PASSWORD`. A restarted container stays the same:
# the file that the entrypoint wrote at the first start must not look like a user that somebody took care of.
# A server with a password is the control: its ports are open.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

declare -A cids
cleanup() {
  local code=$? cid
  for cid in "${cids[@]}"; do
    [ "$code" -eq 0 ] || dumpServerLogs "$cid"
    docker rm -vf "$cid" > /dev/null
  done
}
trap cleanup EXIT

cids[none]="$(docker run -d --name "$(cname)" "$image")"
cids[user]="$(docker run -d -e CLICKHOUSE_USER=listen_test_user --name "$(cname)" "$image")"
cids[access]="$(docker run -d -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 --name "$(cname)" "$image")"
cids[mounted]="$(docker run -d -v "$dir/profile.xml":/etc/clickhouse-server/users.d/profile.xml:ro --name "$(cname)" "$image")"
# `users.xml` is merged after `default-user.xml`, the file of the entrypoint.
cids[overridden]="$(docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password -v "$dir/empty-password.xml":/etc/clickhouse-server/users.d/users.xml:ro --name "$(cname)" "$image")"
cids[password]="$(docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password --name "$(cname)" "$image")"

declare -A users=([none]=default [user]=listen_test_user [access]=default [mounted]=default [overridden]=default [password]=default)
declare -A passwords=([password]=listen_test_password)

localQuery() {
  local name="$1"
  shift
  docker exec "${cids[$name]}" clickhouse-client --user "${users[$name]}" --password "${passwords[$name]:-}" --query "$*"
}

waitForServer() {
  # shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
  . "$TESTS_LIB_DIR/retry.sh" \
    --cid "${cids[$1]}" \
    --image "$image" \
    --tries "$CLICKHOUSE_TEST_TRIES" \
    --sleep "$CLICKHOUSE_TEST_SLEEP" \
    localQuery "$1" SELECT 1
}

# Whether a port accepts TCP connections from another container. Not every port speaks the native protocol, so
# the client may fail on an open one too, but only a closed port fails with `Connection refused`.
portOpen() {
  local name="$1" port="$2" out
  out="$(timeout 60 docker run --rm --link "${cids[$name]}":clickhouse "$image" \
    clickhouse-client --host clickhouse --port "$port" --connect_timeout 2 --receive_timeout 2 --send_timeout 2 \
    --query 'SELECT 1' 2>&1 || true)"
  ! grep -F 'Connection refused' > /dev/null <<< "$out"
}

# The native, HTTP and interserver ports.
checkPorts() {
  local name="$1" expected="$2" port
  for port in 9000 8123 9009; do
    if [ "$expected" = closed ] && portOpen "$name" "$port"; then
      echo "$name: port $port accepts connections from another container without a password" >&2
      exit 1
    fi
    if [ "$expected" = open ] && ! portOpen "$name" "$port"; then
      echo "$name: port $port does not accept connections from another container with a password" >&2
      exit 1
    fi
  done
}

for name in none user access mounted overridden password; do
  waitForServer "$name"
  [ "$(localQuery "$name" 'SELECT currentUser()')" = "${users[$name]}" ]
done

for name in none user access mounted overridden; do
  checkPorts "$name" closed
done
checkPorts password open

# The mounted file is still in effect.
[ "$(localQuery mounted "SELECT value FROM system.settings WHERE name = 'readonly'")" = 1 ]

for name in none password; do
  docker restart "${cids[$name]}" > /dev/null
  waitForServer "$name"
done
checkPorts none closed
checkPorts password open
