#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the build of the fast test has no libssh, so --ssh-key-file throws SUPPORT_IS_DISABLED.

# `--ssh-key-file` without a file name looks the key up the way `ssh` does, so the ssh configuration is
# read first: the host, the user and the port select the matching `Host` and `Match` sections, and then
# `~/.ssh/config` is parsed. See the contract at src/Common/SSHWrapper.cpp:456-489.
#
# Neither step may be passed over silently. Without them the lookup would fall back to the built-in
# default identities and could offer a key that the configuration never meant for this host, so a host
# or a port that libssh refuses, and a configuration file it cannot parse, end the client with
# LIBSSH_ERROR. The host and the port are refused here because they name no reachable server at all:
# the connection could not be made with them either way, which is what makes the error the right answer.
#
# With every input accepted the lookup runs to the end and reports what it found: no key, because the
# home directory of the test is empty and no ssh-agent is reachable (BAD_ARGUMENTS).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

unset SSH_AUTH_SOCK

SSH_HOME="${CLICKHOUSE_TMP}/ssh_config_home_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${SSH_HOME}"
mkdir -p "${SSH_HOME}/.ssh"
chmod 700 "${SSH_HOME}/.ssh"
trap 'rm -rf "${SSH_HOME}"' EXIT

# No connection is ever opened: the key is looked up while the connection parameters are built, so every
# case ends in the client. Only the name of the error code is asserted; the message of the client carries
# the temporary home directory, which is not stable. `${CLICKHOUSE_CLIENT_BINARY}` without the options of
# the suite: a second `--host` would be a second server to try, not a replacement of the first one.
function run_client()
{
    HOME="${SSH_HOME}" ${CLICKHOUSE_CLIENT_BINARY} --ssh-key-file '' \
        --host "${1}" --port "${2}" --user default \
        --query "SELECT 'the ssh configuration of the client was read'" 2>&1 \
        | grep -o -e '(LIBSSH_ERROR)' -e '(BAD_ARGUMENTS)'
}

echo '--- The host and the port are accepted, so the lookup runs and finds no key'
run_client "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_TCP}"

echo '--- A host name that libssh refuses stops the lookup'
run_client 'a host name with spaces' "${CLICKHOUSE_PORT_TCP}"

echo '--- The port 0 stops the lookup'
run_client "${CLICKHOUSE_HOST}" 0

echo '--- A ~/.ssh/config that cannot be parsed stops the lookup'
cat > "${SSH_HOME}/.ssh/config" <<'EOF'
ProxyJump ::::
EOF
run_client "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_TCP}"
