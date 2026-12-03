#!/bin/bash
# Verify that the server does not accept connections from other hosts unless the access is protected. Without a
# password it listens only on the loopback interface: another container gets `Connection refused` on every port,
# not an authentication error, while a client inside the container connects.
# It is checked for every way to end up without a password: no `CLICKHOUSE_*` user settings, a user from
# `CLICKHOUSE_USER` without `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` without a password,
# a mounted `users.d` file that changes only other properties of `default`, a mounted file that defines `default`
# without a password again, after the user created from `CLICKHOUSE_PASSWORD`, a mounted file that does the same to
# the user created from `CLICKHOUSE_USER`, a `default` with several `auth_methods`, one of which is an empty
# password: any of the methods lets the user in, and a `default` whose password is given as the hash of an empty
# password. A restarted container stays the same:
# the file that the entrypoint wrote at the first start must not look like a user that somebody took care of.
# A server with a password is the control: its ports are open. So are the ports of a server whose password hash is
# encrypted in the configuration (the entrypoint has to read it as the server does, decrypted), and of a server
# whose `default` has no password but needs a one-time password: the server does not let a client in without the code.
# The last two cases are servers whose users are not the ones that `CLICKHOUSE_PASSWORD` protects: the server
# arguments select another configuration file with another users file, or the configuration has a second users file,
# both with the `default` user of the image, without a password and open to any address. `entrypoint.sh` cannot check
# the users there and keeps the server on the loopback interface; `clickhouse docker-init` applies the password to
# the users file that the server loads, or refuses to start with several of them. Either way, another container
# must not get access without a password.
# The same holds with a property of a user in the server arguments (`-- --users.default.password=`): the server reads
# the users from the configuration files and not from its command line, so the password from `CLICKHOUSE_PASSWORD`
# stays in effect, also when the users are in the main configuration (`user_directories` is removed), where the
# command line is combined with that very file. `entrypoint.sh` does not start with the users in the main configuration.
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
    docker rm -vf "$cid" > /dev/null
  done
  docker rm -vf "$config_cid" > /dev/null
  rm -rf "$config"
}
trap cleanup EXIT

# The files of the image for the last two cases: its `config.xml` under another name, with the wildcard `listen_host`
# entries of the image in the directory merged into it, and its `users.xml` as another users file.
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
cids[access]="$(docker run -d -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 --name "$(cname)" "$image")"
cids[mounted]="$(docker run -d -v "$dir/profile.xml":/etc/clickhouse-server/users.d/profile.xml:ro --name "$(cname)" "$image")"
# `users.xml` is merged after `default-user.xml`, the file of the entrypoint.
cids[overridden]="$(docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password -v "$dir/empty-password.xml":/etc/clickhouse-server/users.d/users.xml:ro --name "$(cname)" "$image")"
cids[user_overridden]="$(docker run -d -e CLICKHOUSE_USER=listen_test_user -e CLICKHOUSE_PASSWORD=listen_test_password -v "$dir/empty-user-password.xml":/etc/clickhouse-server/users.d/users.xml:ro --name "$(cname)" "$image")"
cids[methods]="$(docker run -d -v "$dir/auth-methods.xml":/etc/clickhouse-server/users.d/auth-methods.xml:ro --name "$(cname)" "$image")"
cids[hash]="$(docker run -d -v "$dir/empty-password-hash.xml":/etc/clickhouse-server/users.d/empty-password-hash.xml:ro --name "$(cname)" "$image")"
cids[password]="$(docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password --name "$(cname)" "$image")"
cids[encrypted]="$(
  docker run -d \
    -v "$dir/encryption-key.xml":/etc/clickhouse-server/config.d/encryption-key.xml:ro \
    -v "$dir/encrypted-password.xml":/etc/clickhouse-server/users.d/encrypted-password.xml:ro \
    --name "$(cname)" "$image"
)"
cids[otp]="$(docker run -d -v "$dir/one-time-password.xml":/etc/clickhouse-server/users.d/one-time-password.xml:ro --name "$(cname)" "$image")"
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
cids[argument]="$(docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password --name "$(cname)" "$image" -- --users.default.password=)"
cids[main_config]="$(
  docker run -d -e CLICKHOUSE_PASSWORD=listen_test_password \
    -v "$dir/users-in-main-config.xml":/etc/clickhouse-server/config.d/users-in-main-config.xml:ro \
    --name "$(cname)" "$image" -- --users.default.password=
)"

declare -A users=(
  [none]=default [user]=listen_test_user [access]=default [mounted]=default [overridden]=default
  [user_overridden]=listen_test_user [methods]=default [hash]=default [password]=default [encrypted]=default
)
declare -A passwords=([password]=listen_test_password [encrypted]=listen_test_password)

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
      echo "$name: port $port does not accept connections from another container, although the user is protected" >&2
      exit 1
    fi
  done
}

for name in none user access mounted overridden user_overridden methods hash password encrypted; do
  waitForServer "$name"
  [ "$(localQuery "$name" 'SELECT currentUser()')" = "${users[$name]}" ]
done

for name in none user access mounted overridden user_overridden methods hash; do
  checkPorts "$name" closed
done
checkPorts password open
checkPorts encrypted open

# The mounted file is still in effect.
[ "$(localQuery mounted "SELECT value FROM system.settings WHERE name = 'readonly'")" = 1 ]

running() {
  [ "$(docker inspect -f '{{.State.Running}}' "${cids[$1]}")" = true ]
}

# The password is in effect or not, depending on the entrypoint.
localQueryWithAnyPassword() {
  docker exec "${cids[$1]}" clickhouse-client --password listen_test_password --query 'SELECT 1' > /dev/null 2>&1 \
    || docker exec "${cids[$1]}" clickhouse-client --password '' --query 'SELECT 1' > /dev/null 2>&1
}

remoteQueryWithoutPassword() {
  timeout 60 docker run --rm --link "${cids[$1]}":clickhouse "$image" \
    clickhouse-client --host clickhouse --password '' --connect_timeout 2 --query 'SELECT 1' > /dev/null 2>&1
}

for name in alternate several argument main_config; do
  # Until the server answers, or the container stops: the entrypoint may refuse the configuration.
  for _ in $(seq 1 "$((CLICKHOUSE_TEST_TRIES * CLICKHOUSE_TEST_SLEEP))"); do
    if ! running "$name" || localQueryWithAnyPassword "$name"; then
      break
    fi
    sleep 1
  done
  if running "$name"; then
    # The server is up: otherwise the check below would pass for a server that is not ready yet.
    localQueryWithAnyPassword "$name"
    if remoteQueryWithoutPassword "$name"; then
      echo "$name: the server accepts connections from another container without a password" >&2
      exit 1
    fi
  fi
done
if ! running argument; then
  echo "argument: the server does not start with a property of a user in the server arguments" >&2
  exit 1
fi

# The server answers a local client, even if it does not let the client in.
serverAnswers() {
  local out
  out="$(docker exec "${cids[$1]}" clickhouse-client --password '' --query 'SELECT 1' 2>&1 || true)"
  grep -F 'Received from' > /dev/null <<< "$out"
}

# The one-time password protects the user: the ports are open, and a client without the code is not let in.
for _ in $(seq 1 "$((CLICKHOUSE_TEST_TRIES * CLICKHOUSE_TEST_SLEEP))"); do
  if ! running otp || serverAnswers otp; then
    break
  fi
  sleep 1
done
serverAnswers otp
checkPorts otp open
if remoteQueryWithoutPassword otp; then
  echo "otp: the server lets a client in without the one-time password" >&2
  exit 1
fi

for name in none password; do
  docker restart "${cids[$name]}" > /dev/null
  waitForServer "$name"
done
checkPorts none closed
checkPorts password open
