#!/usr/bin/env bash
# Tags: no-fasttest

# The credentials of the `<nats>` section of the server configuration are used only by a table that takes its NATS
# server from a named collection defined in the server configuration file.
# No broker is needed: the global credentials file does not exist, and it is opened before the connection attempt,
# so its path is in the error exactly when the table uses it. Each case prints two flags of its error:
# a connection was attempted (CANNOT_CONNECT_NATS) and the global credentials file was used.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

# The user may override the destination of a named collection: it can read its secrets.
cat > "${work_dir}/users.xml" <<EOF
<clickhouse>
    <profiles>
        <default></default>
    </profiles>
    <users>
        <default>
            <password></password>
            <networks>
                <ip>::/0</ip>
            </networks>
            <profile>default</profile>
            <quota>default</quota>
            <named_collection_control>1</named_collection_control>
            <show_named_collections>1</show_named_collections>
            <show_named_collections_secrets>1</show_named_collections_secrets>
        </default>
    </users>
    <quotas>
        <default></default>
    </quotas>
</clickhouse>
EOF

cat > "${work_dir}/config.xml" <<EOF
<clickhouse>
    <users_config>${work_dir}/users.xml</users_config>
    <nats>
        <credential_file>${work_dir}/global.creds</credential_file>
    </nats>
    <named_collections>
        <nats_from_config>
            <nats_url>127.0.0.1:1</nats_url>
            <nats_subjects>subject</nats_subjects>
            <nats_format>JSONEachRow</nats_format>
            <nats_startup_connect_tries>1</nats_startup_connect_tries>
            <nats_reconnect_wait>1</nats_reconnect_wait>
        </nats_from_config>
    </named_collections>
</clickhouse>
EOF

settings="nats_subjects = 'subject', nats_format = 'JSONEachRow', nats_startup_connect_tries = 1, nats_reconnect_wait = 1"

function check()
{
    local error
    error=$($CLICKHOUSE_LOCAL --config-file "${work_dir}/config.xml" --query "$1" 2>&1)
    echo "$(grep -c 'CANNOT_CONNECT_NATS' <<< "$error") $(grep -c 'global.creds' <<< "$error")"
}

echo "the destination is defined in SQL"
check "CREATE TABLE t (key UInt64) ENGINE = NATS SETTINGS nats_url = '127.0.0.1:1', ${settings}"
check "CREATE TABLE t (key UInt64) ENGINE = NATS SETTINGS nats_server_list = '127.0.0.1:1', ${settings}"

echo "the destination is the one of a named collection in the configuration"
check "CREATE TABLE t (key UInt64) ENGINE = NATS(nats_from_config)"

echo "the destination of the named collection is changed by the query"
check "CREATE TABLE t (key UInt64) ENGINE = NATS(nats_from_config, nats_url = '127.0.0.2:1')"
check "CREATE TABLE t (key UInt64) ENGINE = NATS(nats_from_config) SETTINGS nats_server_list = '127.0.0.2:1'"
check "CREATE TABLE t (key UInt64) ENGINE = NATS(nats_from_config, \`nats_url[0]\` = '127.0.0.2:1')"

echo "the destination is the one of a named collection created by SQL"
check "CREATE NAMED COLLECTION sql_nats AS nats_url = '127.0.0.1:1', ${settings};
       CREATE TABLE t (key UInt64) ENGINE = NATS(sql_nats)"

rm -rf "${work_dir}"
