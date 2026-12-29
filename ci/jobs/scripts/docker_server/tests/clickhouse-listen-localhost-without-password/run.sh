#!/bin/bash
# Verify that the server does not accept connections from other hosts unless the access is protected. Without a
# password it listens only on the loopback interface: a connection to the address of the container in the network of
# the containers, where other hosts connect to, gets `Connection refused`, not an authentication error, while a client
# inside the container connects through the loopback interface.
# It is checked for the ways to end up without a password: no `CLICKHOUSE_*` user settings, a user from
# `CLICKHOUSE_USER` without `CLICKHOUSE_PASSWORD`, a mounted `users.d` file that changes only other properties of
# `default`, a mounted file that defines the user created from `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD` again,
# without a password, and a `default` with several `auth_methods`, one of which is the hash of an empty password: any
# of the methods lets the user in. A restarted container stays the same: the file that the entrypoint wrote at the
# first start must not look like a user that somebody took care of.
# A server with a password is the control: its ports are open. So are the ports of a server whose users are protected
# in a way that only the server can tell: `default` has no password but needs a one-time password, without which the
# server does not let a client in, and the password hash of the user from `CLICKHOUSE_USER` is encrypted in the
# configuration, so it has to be read as the server reads it, decrypted.
# Which authentication accepts an empty password is the answer of the server's own code, checked in detail by the
# stateless tests of `clickhouse extract-from-config --user-accepts-empty-password`; here, that the entrypoint uses it.
# The last cases are servers whose users could differ from the ones that `CLICKHOUSE_PASSWORD` protects. The server
# arguments select another configuration file with another users file, or the configuration has a second users file,
# both with the `default` user of the image, without a password and open to any address: the entrypoint applies
# the password to the users file that the server loads, and refuses to start with several of them. And a property of
# a user in the server arguments (`-- --users.default.password=`) with the users in the main configuration
# (`user_directories` is removed), where the command line is combined with that very file: the server reads the users
# from the configuration files and not from its command line, so the password stays in effect. Either way, a client
# with a non-local address must not get access without a password.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

declare -A cids
config="$(mktemp -d)"
config_cid="$(docker create "$image")"
cleanup() {
  local code=$? cid
  for cid in "${cids[@]}"; do
    [ "$code" -eq 0 ] || dumpServerLogs "$cid"
  done
  docker rm -vf "${cids[@]}" "$config_cid" > /dev/null
  rm -rf "$config"
}
trap cleanup EXIT

# The files of the image for the cases with other users files: its `config.xml` under another name, with the wildcard
# `listen_host` entries of the image in the directory merged into it, and its `users.xml` as another users file.
docker cp "$config_cid:/etc/clickhouse-server/config.xml" "$config/alternate.xml"
docker cp "$config_cid:/etc/clickhouse-server/config.d/docker_related_config.xml" "$config/docker_related_config.xml"
docker cp "$config_cid:/etc/clickhouse-server/users.xml" "$config/other-users.xml"
cat > "$config/other-users-path.xml" <<'XML'
<clickhouse>
    <user_directories>
        <users_xml>
            <path>other-users.xml</path>
        </users_xml>
    </user_directories>
</clickhouse>
XML
cat > "$config/second-users-file.xml" <<'XML'
<clickhouse>
    <users_config>other-users.xml</users_config>
</clickhouse>
XML
chmod -R a+rX "$config"

cids[none]="$(docker run -d --name "$(cname)" "$image")"
cids[user]="$(docker run -d -e CLICKHOUSE_USER=listen_test_user --name "$(cname)" "$image")"
cids[mounted]="$(docker run -d -v "$dir/profile.xml":/etc/clickhouse-server/users.d/profile.xml:ro --name "$(cname)" "$image")"
# `users.xml` is merged after `default-user.xml`, the file of the entrypoint.
cids[user_overridden]="$(docker run -d -e CLICKHOUSE_USER=listen_test_user -e CLICKHOUSE_PASSWORD=listen_test_password -v "$dir/empty-user-password.xml":/etc/clickhouse-server/users.d/users.xml:ro --name "$(cname)" "$image")"
cids[methods]="$(docker run -d -v "$dir/auth-methods.xml":/etc/clickhouse-server/users.d/auth-methods.xml:ro --name "$(cname)" "$image")"
cids[password]="$(docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password --name "$(cname)" "$image")"
cids[alternate]="$(
  docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password \
    -v "$config/alternate.xml":/etc/clickhouse-server/alternate.xml:ro \
    -v "$config/docker_related_config.xml":/etc/clickhouse-server/alternate.d/docker_related_config.xml:ro \
    -v "$config/other-users-path.xml":/etc/clickhouse-server/alternate.d/other-users-path.xml:ro \
    -v "$config/other-users.xml":/etc/clickhouse-server/other-users.xml:ro \
    --name "$(cname)" "$image" -- --config-file=/etc/clickhouse-server/alternate.xml
)"
cids[several]="$(
  docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password \
    -v "$config/second-users-file.xml":/etc/clickhouse-server/config.d/second-users-file.xml:ro \
    -v "$config/other-users.xml":/etc/clickhouse-server/other-users.xml:ro \
    --name "$(cname)" "$image"
)"
cids[main_config]="$(
  docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password \
    -v "$dir/users-in-main-config.xml":/etc/clickhouse-server/config.d/users-in-main-config.xml:ro \
    --name "$(cname)" "$image" -- --users.default.password=
)"

declare -A users=(
  [none]=default [user]=listen_test_user [mounted]=default [user_overridden]=listen_test_user [methods]=default
  [password]=default [protected]=listen_test_user
)
declare -A passwords=([password]=listen_test_password [protected]=listen_test_password)

fail() {
  echo "$*" >&2
  exit 1
}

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

# A client inside the container that connects to the address of the container in the network of the containers
# instead of the loopback interface. A server that listens only on the loopback interface refuses the connection,
# and for a server that listens on all interfaces it is a client with a non-local address, like the one of another
# host. It needs no other container, which takes seconds to start.
networkClient() {
  local name="$1" address
  shift
  address="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "${cids[$name]}")"
  docker exec "${cids[$name]}" clickhouse-client --host "$address" --connect_timeout 2 "$@"
}

# Whether a port accepts TCP connections on the network address. Not every port speaks the native protocol, so
# the client may fail on an open one too, but only a closed port fails with `Connection refused`.
portOpen() {
  local name="$1" port="$2" out
  out="$(networkClient "$name" --port "$port" --password '' --receive_timeout 2 --send_timeout 2 --query 'SELECT 1' 2>&1 || true)"
  ! grep -F 'Connection refused' > /dev/null <<< "$out"
}

checkPorts() {
  local name="$1" expected="$2" port
  shift 2
  for port in "$@"; do
    if [ "$expected" = closed ] && portOpen "$name" "$port"; then
      echo "$name: port $port accepts connections from other hosts without a password" >&2
      exit 1
    fi
    if [ "$expected" = open ] && ! portOpen "$name" "$port"; then
      echo "$name: port $port does not accept connections from other hosts, although the users are protected" >&2
      exit 1
    fi
  done
}

# The OpenSSL FIPS build cannot decrypt the GCM-SIV value of `protected-users.xml`, so it has no `protected` server.
waitForServer none
protected=()
if [ "$(localQuery none "SELECT value FROM system.build_options WHERE name = 'USE_OPENSSL_FIPS'")" != 1 ]; then
  protected=(protected)
  cids[protected]="$(
    docker run -d -e CLICKHOUSE_USER=listen_test_user -e CLICKHOUSE_PASSWORD=listen_test_password \
      -v "$dir/encryption-key.xml":/etc/clickhouse-server/config.d/encryption-key.xml:ro \
      -v "$dir/protected-users.xml":/etc/clickhouse-server/users.d/users.xml:ro \
      --name "$(cname)" "$image"
  )"
fi

for name in none user mounted user_overridden methods password "${protected[@]}"; do
  waitForServer "$name"
  [ "$(localQuery "$name" 'SELECT currentUser()')" = "${users[$name]}" ] \
    || fail "$name: a local client is not the user ${users[$name]}"
done

# The native, HTTP and interserver ports: the listeners are restricted all together.
checkPorts none closed 9000 8123 9009
checkPorts password open 9000 8123 9009
for name in user mounted user_overridden methods; do
  checkPorts "$name" closed 9000
done
for name in "${protected[@]}"; do
  checkPorts "$name" open 9000
done

# The mounted file is still in effect.
[ "$(localQuery mounted "SELECT value FROM system.settings WHERE name = 'readonly'")" = 1 ] \
  || fail "mounted: the mounted users file is not in effect"

# The password is needed, and it is enough.
[ "$(networkClient password --user default --password listen_test_password --query 'SELECT 1')" = 1 ] \
  || fail "password: a client with a non-local address is not let in with the password"
for name in "${protected[@]}"; do
  [ "$(networkClient "$name" --user listen_test_user --password listen_test_password --query 'SELECT 1')" = 1 ] \
    || fail "$name: a client with a non-local address is not let in with the password"
done
for name in password "${protected[@]}"; do
  if networkClient "$name" --user default --password '' --query 'SELECT 1' > /dev/null 2>&1; then
    echo "$name: the server lets a client in without a password or a one-time password" >&2
    exit 1
  fi
done

running() {
  [ "$(docker inspect -f '{{.State.Running}}' "${cids[$1]}")" = true ]
}

localQueryWithPassword() {
  docker exec "${cids[$1]}" clickhouse-client --password listen_test_password --query 'SELECT 1' > /dev/null 2>&1
}

# The password is in effect for the users that the server loads.
for name in alternate main_config; do
  # Until the server answers, or the container stops.
  for _ in $(seq 1 "$((CLICKHOUSE_TEST_TRIES * CLICKHOUSE_TEST_SLEEP))"); do
    if ! running "$name" || localQueryWithPassword "$name"; then
      break
    fi
    sleep 1
  done
  running "$name" || fail "$name: the container stopped"
  # The server is up: otherwise the checks below would pass for a server that is not ready yet.
  localQueryWithPassword "$name" || fail "$name: the server does not let a local client in with the password"
  if docker exec "${cids[$name]}" clickhouse-client --password '' --query 'SELECT 1' > /dev/null 2>&1; then
    fail "$name: the server lets a local client in without the password"
  fi
  if networkClient "$name" --password '' --query 'SELECT 1' > /dev/null 2>&1; then
    fail "$name: the server lets a client with a non-local address in without a password"
  fi
done

# With several users files the entrypoint refuses to start: the password would protect the users of one of them only.
if ! exit_code="$(timeout 120 docker wait "${cids[several]}")"; then
  fail "several: the container is still running instead of refusing several users files"
fi
[ "$exit_code" != 0 ] || fail "several: the container exited with code 0 instead of refusing several users files"
docker logs "${cids[several]}" 2>&1 | grep -F 'several users configuration files' > /dev/null \
  || fail "several: the container failed for another reason than the several users configuration files"

# The same from another container, once for a server without a password and once for a protected one: the checks
# above connect to the address that another container connects to. The standard error has the error of the client,
# and it may have a warning of `docker run` about `--link`, so the output is searched, not compared as a whole.
fromAnotherContainer() {
  timeout 60 docker run --rm --link "${cids[$1]}":clickhouse "$image" \
    clickhouse-client --host clickhouse --password "${passwords[$1]:-}" --connect_timeout 2 --query 'SELECT 1' 2>&1 || true
}
out="$(fromAnotherContainer none)"
grep -F 'Connection refused' > /dev/null <<< "$out" \
  || fail "none: a connection from another container is not refused: $out"
out="$(fromAnotherContainer password)"
grep -F -x 1 > /dev/null <<< "$out" \
  || fail "password: another container is not let in with the password: $out"

docker restart "${cids[none]}" > /dev/null
waitForServer none
checkPorts none closed 9000
