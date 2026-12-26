#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A private key that OpenSSL cannot decode: the error lists the errors of OpenSSL, which start with `error:` and not
# with the id of the thread.
key='{"type": "service_account", "client_email": "a@example.com", "token_uri": "https://oauth2.googleapis.com/token", "private_key": "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"}'
$CLICKHOUSE_CLIENT -q "SELECT * FROM bigquery('project', 'dataset', 'table', service_account_key = '$key')" 2>&1 \
    | grep -oE 'Failed to load key: [0-9A-Fa-f]*:?error:' | head -n 1
