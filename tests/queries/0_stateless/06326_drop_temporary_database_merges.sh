#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rejected DROP / DETACH / TRUNCATE on `_temporary_and_external_tables` must not
# call `flushAndPrepareForShutdown` on other sessions' temporary MergeTree tables.

owner_url="${CLICKHOUSE_URL}&session_id=06326_victim_${CLICKHOUSE_DATABASE}&session_timeout=600"
other_url="${CLICKHOUSE_URL}&session_id=06326_other_${CLICKHOUSE_DATABASE}&session_timeout=600"

owner()
{
    ${CLICKHOUSE_CURL} -sS "$owner_url" --data-binary "$1"
}

other()
{
    ${CLICKHOUSE_CURL} -sS "$other_url" --data-binary "$1"
}

owner 'CREATE TEMPORARY TABLE victim (k UInt64) ENGINE = MergeTree ORDER BY k'
owner 'INSERT INTO victim VALUES (1)'
owner 'OPTIMIZE TABLE victim FINAL'

other 'DROP DATABASE _temporary_and_external_tables' | grep -o -m 1 'DATABASE_ACCESS_DENIED'
owner 'INSERT INTO victim VALUES (2)'
owner 'OPTIMIZE TABLE victim FINAL'

other 'DETACH DATABASE _temporary_and_external_tables' | grep -o -m 1 'DATABASE_ACCESS_DENIED'
owner 'INSERT INTO victim VALUES (3)'
owner 'OPTIMIZE TABLE victim FINAL'

other 'TRUNCATE DATABASE _temporary_and_external_tables' | grep -o -m 1 'DATABASE_ACCESS_DENIED'
owner 'INSERT INTO victim VALUES (4)'
owner 'OPTIMIZE TABLE victim FINAL'

other 'TRUNCATE ALL TABLES FROM _temporary_and_external_tables' | grep -o -m 1 'DATABASE_ACCESS_DENIED'
owner 'INSERT INTO victim VALUES (5)'
owner 'OPTIMIZE TABLE victim FINAL'

owner 'SELECT k FROM victim ORDER BY k'
owner 'DROP TEMPORARY TABLE victim'
