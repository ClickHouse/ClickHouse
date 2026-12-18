#!/usr/bin/env bash
# Tags: no-fasttest, no-openssl-fips
# no-fasttest: the fast test build has neither SSH key authentication nor TLS.
# no-openssl-fips: authenticates with an ssh-ed25519 key, which is not FIPS-approved and is rejected on FIPS builds.

# `ssh_key` authentication over the native protocol signs the name of the host the client connects to,
# and the server accepts the login only if that name is in `ssh_key_auth.accepted_hosts`
# (`tests/config/config.d/ssh_key_auth.xml`: `localhost`, `127.0.0.1`, `::1`, and `SSH-KEY-AUTH-TEST-[0-9]+\.example\.com`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${TMP_DIR}"

ssh-keygen -q -t ed25519 -N '' -f "${TMP_DIR}/id_ed25519"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 -subj '/CN=localhost' \
    -keyout "${TMP_DIR}/relay.key" -out "${TMP_DIR}/relay.crt" 2>/dev/null

USER_NAME="ssh_user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${USER_NAME};
    CREATE USER ${USER_NAME} IDENTIFIED WITH ssh_key BY KEY '$(awk '{print $2}' "${TMP_DIR}/id_ed25519.pub")' TYPE 'ssh-ed25519';
"

# The client binary is invoked directly, because `${CLICKHOUSE_CLIENT}` already carries `--host` and `--port`,
# and the first value of a repeated option wins.
function run_client()
{
    local host=$1 port=$2
    shift 2
    ${CLICKHOUSE_CLIENT_BINARY} --host "${host}" --port "${port}" "$@" \
        --user "${USER_NAME}" --ssh-key-file "${TMP_DIR}/id_ed25519" \
        --query "SELECT currentUser() = '${USER_NAME}'" 2>&1 | grep -o -m1 -e '^1$' -e 'AUTHENTICATION_FAILED'
}

# Runs the client through a single-connection relay to the given server port.
# The client connects to the relay by the address it listens on, so that is the name the client signs.
function run_through_relay()
{
    local front=$1 backend_port=$2 back=$3 listen_address=$4
    shift 4
    local port_file="${TMP_DIR}/relay_${front}_${back}_${backend_port}_${listen_address}.port"
    python3 "${CUR_DIR}/helpers/tls_relay.py" "${front}" "${CLICKHOUSE_HOST}" "${backend_port}" "${back}" \
        "${TMP_DIR}/relay.crt" "${TMP_DIR}/relay.key" "${port_file}" "${listen_address}" &
    local relay_pid=$!
    for _ in $(seq 1 100)
    do
        [ -s "${port_file}" ] && break
        sleep 0.1
    done
    run_client "${listen_address}" "$(cat "${port_file}")" "$@"
    wait "${relay_pid}"
}

echo '--- plaintext port'
run_client "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_TCP}"

echo '--- secure port'
run_client "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_TCP_SECURE}" --secure --accept-invalid-certificate

echo '--- TLS terminated in front of the plaintext port, at a name the server accepts (a load balancer)'
run_through_relay tls "${CLICKHOUSE_PORT_TCP}" raw 127.0.0.1 --secure --accept-invalid-certificate

echo '--- TLS terminated and opened again in front of the secure port, at a name the server accepts'
run_through_relay tls "${CLICKHOUSE_PORT_TCP_SECURE}" tls 127.0.0.1 --secure --accept-invalid-certificate

echo '--- relay at a name the server does not accept'
run_through_relay raw "${CLICKHOUSE_PORT_TCP}" raw 127.0.0.2

# The protocol-level cases use a minimal native-protocol peer over the plaintext port.
function run_peer()
{
    python3 "${CUR_DIR}/helpers/ssh_key_auth_peer.py" client "${CLICKHOUSE_HOST}" "${CLICKHOUSE_PORT_TCP}" \
        "${USER_NAME}" "${TMP_DIR}/id_ed25519" "$@"
}

echo '--- a listed name'
run_peer host host localhost

echo '--- a name matching the regular expression, in another case and with a trailing dot'
run_peer host host ssh-key-auth-test-7.EXAMPLE.COM.

echo '--- a name that the regular expression matches only in part'
run_peer host host ssh-key-auth-test-7.example.com.evil.com

echo '--- a name the server does not accept'
run_peer host host evil.example.com

echo '--- a listed name sent next to a signature over another name, as after a relay has replaced the name'
run_peer host host evil.example.com localhost

echo '--- no valid signature, at a listed name and at a name the server does not accept: the same reply'
run_peer garbage host localhost
run_peer garbage host evil.example.com

echo '--- a client that signs the legacy message'
run_peer legacy legacy

echo '--- the message with the host name in the legacy response, as after a relay has replaced the response packet'
run_peer host legacy localhost

echo '--- the legacy message in the response with a host name'
run_peer legacy host localhost

echo '--- the legacy message over the challenge without the suffix, as after a relay has removed it'
run_peer legacy-without-suffix legacy

# The client binary against a peer that plays the server.
function run_server_peer()
{
    local port_file="${TMP_DIR}/server_$1.port"
    python3 "${CUR_DIR}/helpers/ssh_key_auth_peer.py" server "${port_file}" "$1" &
    local server_pid=$!
    for _ in $(seq 1 100)
    do
        [ -s "${port_file}" ] && break
        sleep 0.1
    done
    ${CLICKHOUSE_CLIENT_BINARY} --host 127.0.0.1 --port "$(cat "${port_file}")" \
        --user "${USER_NAME}" --ssh-key-file "${TMP_DIR}/id_ed25519" --query "SELECT 1" > /dev/null 2>&1
    wait "${server_pid}"
}

echo '--- the client against an old server: the signature is over the exact legacy message'
run_server_peer random

echo '--- the client given bytes in front of a challenge with the suffix, as a relay that moves bytes of Hello into it'
run_server_peer shifted

echo '--- a valid signature at a name the server does not accept counts as a failed login'
${CLICKHOUSE_CLIENT} --query "CREATE QUOTA ${USER_NAME}_quota FOR INTERVAL 1 year MAX failed_sequential_authentications = 1 TO ${USER_NAME}"
run_peer host host evil.example.com
run_peer host host localhost
${CLICKHOUSE_CLIENT} --query "DROP QUOTA ${USER_NAME}_quota"

${CLICKHOUSE_CLIENT} --query "DROP USER ${USER_NAME}"
rm -rf "${TMP_DIR}"
