#!/usr/bin/env bash
# Tags: no-random-settings
# Tag no-random-settings: the test sets `use_uncompressed_cache` itself and checks that it is not rejected.

# The initiator must carry an explicit `use_uncompressed_cache = 0` to a remote server without violating the
# constraints of the remote user: the remote server quietly clamps the settings of a secondary query, so a
# remote user with `use_uncompressed_cache = 1 CONST` keeps reading through the cache instead of rejecting
# the query with `SETTING_CONSTRAINT_VIOLATION`, whether the automatic mode is enabled or not.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LEAF_USER="leaf_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "DROP USER IF EXISTS ${LEAF_USER}"
$CLICKHOUSE_CLIENT --query "CREATE USER ${LEAF_USER} IDENTIFIED WITH no_password SETTINGS use_uncompressed_cache = 1 CONST"
$CLICKHOUSE_CLIENT --query "GRANT SELECT ON system.one TO ${LEAF_USER}"

for serialize_query_plan in 0 1
do
    $CLICKHOUSE_CLIENT --query "
        SET prefer_localhost_replica = 0, serialize_query_plan = ${serialize_query_plan};

        SELECT dummy FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, one, '${LEAF_USER}', '');

        SET use_uncompressed_cache = 0;
        SELECT dummy FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, one, '${LEAF_USER}', '');

        SELECT dummy FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, one, '${LEAF_USER}', '')
        SETTINGS enable_automatic_use_uncompressed_cache = 1;

        SET enable_automatic_use_uncompressed_cache = 1;
        SELECT dummy FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, one, '${LEAF_USER}', '');

        -- The remote user still has the cache forced on.
        SELECT value FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', system, settings, '${LEAF_USER}', '')
        WHERE name = 'use_uncompressed_cache';
    "
done

$CLICKHOUSE_CLIENT --query "DROP USER ${LEAF_USER}"
