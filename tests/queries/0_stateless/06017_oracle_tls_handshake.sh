#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs SSL support, which the build of the fast test does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The TLS connections of the `oracle` table function to a `TCPS` listener:
# a successful handshake, and the verification of the certificate and of the host name in it.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

# A certificate authority, a server certificate issued by it for the address 127.0.0.1, and another authority.
# The certificates are valid for a hundred years: `openssl` issues them by the clock of the machine, and the server
# verifies them by its own clock, which a job of CI shifts by decades.
openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj "/CN=Test CA" -keyout "$dir/ca.key" -out "$dir/ca.crt" 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj "/CN=Other CA" -keyout "$dir/other_ca.key" -out "$dir/other_ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=127.0.0.1" -keyout "$dir/server.key" -out "$dir/server.csr" 2>/dev/null
printf 'subjectAltName=IP:127.0.0.1\n' > "$dir/server.ext"
openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" -CAcreateserial -days 36500 \
    -extfile "$dir/server.ext" -out "$dir/server.crt" 2>/dev/null

port_file="$dir/port"
log_file="$dir/log"
touch "$log_file"

python3 "$CUR_DIR"/06017_oracle_tls_handshake.python "$port_file" "$log_file" "$dir/server.crt" "$dir/server.key" &
server_pid=$!

cleanup()
{
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    rm -rf "$dir"
}
trap cleanup EXIT

for _ in $(seq 1 300)
do
    [ -s "$port_file" ] && break
    sleep 0.1
done
port=$(cat "$port_file")

ca=$(cat "$dir/ca.crt")
other_ca=$(cat "$dir/other_ca.crt")

query()
{
    local host=$1
    local settings=$2
    $CLICKHOUSE_CLIENT --enable_oracle 1 --query "SELECT * FROM oracle('${host}:${port}', 'service', 'table', 'user', 'password', SETTINGS connect_timeout = 1, secure = 1${settings})" 2>&1 \
        | grep -o -m1 -E "did not complete the login in 1 seconds|certificate verify failed|Unacceptable certificate from localhost" | head -n1
}

echo "The certificate is verified with the given authority:"
query 127.0.0.1 ", ssl_ca_pem = '${ca}'"
tail -n1 "$log_file"

echo "The certificate is issued by another authority:"
query 127.0.0.1 ", ssl_ca_pem = '${other_ca}'"

echo "The certificate is not trusted by the system authorities:"
query 127.0.0.1 ""

echo "The certificate is issued for another host name:"
query localhost ", ssl_ca_pem = '${ca}'"

echo "The certificate is not verified:"
query localhost ", verify_certificate = 0"
tail -n1 "$log_file"
