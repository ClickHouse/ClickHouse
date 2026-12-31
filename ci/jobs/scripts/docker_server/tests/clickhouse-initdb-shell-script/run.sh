#!/bin/bash
# Verify that non-executable `*.sh` init scripts run: the entrypoint gives each of them to a shell of the image with
# `-e -o pipefail`, in the order of their names. The shell is `bash` in the images that have it: `sh` of the Ubuntu
# image (`dash`) rejects `-o pipefail`, so with `sh` no such script would run there, and a script can be written for
# `bash`. The image built `FROM scratch` has no shell, so a busybox is mounted as its `/bin/sh`.
# A script gets the user of the initialization and its password in `CLICKHOUSE_USER` and `CLICKHOUSE_PASSWORD`, from
# where `clickhouse-client` takes them. Here the user is not set in the environment of the container (it is `default`),
# and the password is in a file (`CLICKHOUSE_PASSWORD_FILE`).
# A hidden file is not an init script: the one here has a query that fails.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"
password='shell_script_password'

secrets="$(mktemp -d)"
initdb="$(mktemp -d)"
shell_dir=""
busybox_cid=""
cid=""
trap '[ $? -eq 0 ] || { [ -z "$cid" ] || dumpServerLogs "$cid"; }; [ -z "$cid" ] || docker rm -vf "$cid" > /dev/null; rm -rf "$secrets" "$initdb" ${shell_dir:+"$shell_dir"}' EXIT

chmod 755 "$secrets" "$initdb"
printf '%s\n' "$password" > "$secrets/password"

cat > "$initdb/1-create.sh" <<'SCRIPT'
[ "$CLICKHOUSE_USER" = default ]
clickhouse client --query 'CREATE TABLE default.init_shell_script (user String, shell String) ENGINE = MergeTree ORDER BY shell'
clickhouse client --query "INSERT INTO default.init_shell_script SELECT currentUser(), 'sh'"
SCRIPT

printf 'SELECT throwIf(1);\n' > "$initdb/.hidden.sql"

expected='sh'
shell_args=()
if docker run --rm --entrypoint bash "$image" -c true > /dev/null 2>&1; then
  # The syntax of `bash`: another shell fails on it.
  cat > "$initdb/2-insert.sh" <<'SCRIPT'
shells=(sh bash)
[[ "${#shells[@]}" == 2 ]]
clickhouse client --query "INSERT INTO default.init_shell_script SELECT currentUser(), '${shells[1]}'"
SCRIPT
  expected='bash,sh'
elif ! docker run --rm --entrypoint /bin/sh "$image" -c true > /dev/null 2>&1; then
  shell_dir="$(mktemp -d)"
  busybox_cid="$(docker create busybox:musl)"
  docker cp "$busybox_cid:/bin/busybox" "$shell_dir/sh"
  docker rm -f "$busybox_cid" > /dev/null
  busybox_cid=""
  chmod 755 "$shell_dir" "$shell_dir/sh"
  shell_args=(-v "$shell_dir/sh":/bin/sh:ro)
fi
chmod 644 "$secrets/password" "$initdb"/* "$initdb/.hidden.sql"

cid="$(
  docker run -d \
    "${shell_args[@]}" \
    -e CLICKHOUSE_PASSWORD_FILE=/run/secrets/password \
    -v "$secrets":/run/secrets:ro \
    -v "$initdb":/docker-entrypoint-initdb.d:ro \
    --name "$(cname)" \
    "$image"
)"

chCli() {
  docker exec "$cid" clickhouse-client --password "$password" --query "$*"
}

# The table has the rows only if the scripts ran, each as the user `default` with the password of the file.
checkInitialized() {
  [ "$(docker inspect -f '{{.State.Running}}' "$cid")" = true ] || { echo "the container stopped" >&2; exit 1; }
  [ "$(chCli "SELECT arrayStringConcat(groupArray(shell), ',') FROM (SELECT shell FROM default.init_shell_script WHERE user = 'default' ORDER BY shell)")" = "$expected" ]
}

# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries "$CLICKHOUSE_TEST_TRIES" \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  checkInitialized

if docker logs "$cid" 2>&1 | grep -F '.hidden.sql' > /dev/null; then
  echo "the hidden file was taken for an init script" >&2
  exit 1
fi
