#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the NATS engine is not available in a build without libraries.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `key[0]` and `key.child` set the value that is read as `key`, so they are overrides of `key`:
# the checks of what a query may assign must see them. No broker is needed: the checks run before
# any file or network access.

CONFIG_FILE="${CLICKHOUSE_TMP}/config.yaml"

> "${CONFIG_FILE}" echo "
named_collections:
    nats_no_credentials:
        nats_subjects: 'subject'
        nats_format: 'JSONEachRow'
        nats_startup_connect_tries: 1
        nats_reconnect_wait: 1
    nats_credentials_no_destination:
        nats_subjects: 'subject'
        nats_format: 'JSONEachRow'
        nats_startup_connect_tries: 1
        nats_reconnect_wait: 1
        nats_credentials: 'user JWT and seed'
"

function create()
{
    echo "$1"
    $CLICKHOUSE_LOCAL --config-file "${CONFIG_FILE}" --query "CREATE TABLE t (x UInt64) ENGINE = NATS($1)" 2>&1 \
        | grep -o -m1 -e 'cannot be overridden in a query' -e 'cannot be overridden when credentials come from the server configuration file'
}

# A path to a credentials file is not accepted from a query.
for key in 'nats_credential_file' '`nats_credential_file[0]`' '`nats_credential_file.a`'
do
    create "nats_no_credentials, nats_url = '127.0.0.1:1', $key = '/etc/passwd'"
done

# The credentials of the server configuration are not sent to a destination from a query.
for key in 'nats_url' '`nats_url[0]`' '`nats_url.a`' '`nats_server_list[0]`'
do
    create "nats_credentials_no_destination, $key = '127.0.0.1:1'"
done

rm "${CONFIG_FILE}"
