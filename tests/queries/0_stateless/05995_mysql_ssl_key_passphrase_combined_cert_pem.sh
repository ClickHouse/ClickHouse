#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MySQL integration is not available in the fast test build.

# A client certificate and its encrypted key can be given in one PEM as `ssl_cert_pem`, without `ssl_key_pem`:
# `ssl_key_passphrase` is then the passphrase of the key in that PEM, and must not be rejected as having no key.
# Nothing listens on the port, so the connection fails after the arguments are checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

check() {
    local output
    output=$($CLICKHOUSE_CLIENT --query "$1" 2>&1)
    if grep -qE "no client key was given|ssl_key_passphrase. requires a client key" <<< "$output"; then
        echo "rejected: no client key"
    else
        echo "accepted"
    fi
}

echo "--- a passphrase without a key or a certificate"
check "SELECT * FROM mysql('127.0.0.1:1', 'd', 't', 'u', 'p', ssl_key_passphrase = 'x')"
echo "--- a passphrase with a combined PEM in ssl_cert_pem"
check "SELECT * FROM mysql('127.0.0.1:1', 'd', 't', 'u', 'p', ssl_cert_pem = 'not a certificate', ssl_key_passphrase = 'x')"
echo "--- a passphrase with ssl_key_pem"
check "SELECT * FROM mysql('127.0.0.1:1', 'd', 't', 'u', 'p', ssl_key_pem = 'not a key', ssl_key_passphrase = 'x')"
