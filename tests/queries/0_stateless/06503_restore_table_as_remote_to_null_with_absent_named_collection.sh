#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: BACKUP and RESTORE are not available in the fast test.
# no-replicated-database: a named collection belongs to one server

# A table restored with `restore_replace_external_table_functions_to_null` or `restore_replace_external_engines_to_null`
# becomes a `Null` table, which keeps nothing of the arguments of `remote`. So it is restored also when the named
# collection that the arguments name is absent.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup_name="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
collection="nc_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${collection}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${collection} AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = 'system', table = 'one';
    -- With a column list the table keeps the table function; without one it is stored as a table of the engine.
    CREATE TABLE over_function (dummy UInt8) AS remote(${collection});
    CREATE TABLE over_engine (dummy UInt8) ENGINE = Remote(${collection});
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE over_function, TABLE over_engine TO ${backup_name} SETTINGS structure_only = 1" | cut -f2

$CLICKHOUSE_CLIENT -q "
    DROP TABLE over_function;
    DROP TABLE over_engine;
    DROP NAMED COLLECTION ${collection};
"

$CLICKHOUSE_CLIENT -q "
    RESTORE TABLE over_function FROM ${backup_name}
    SETTINGS structure_only = 1, allow_different_table_def = 1, restore_replace_external_table_functions_to_null = 1" | cut -f2
$CLICKHOUSE_CLIENT -q "
    RESTORE TABLE over_engine FROM ${backup_name}
    SETTINGS structure_only = 1, allow_different_table_def = 1, restore_replace_external_engines_to_null = 1" | cut -f2
$CLICKHOUSE_CLIENT -q "SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name"

$CLICKHOUSE_CLIENT -q "DROP TABLE over_function; DROP TABLE over_engine"
