#!/usr/bin/env bash
# Regression test: the name in the `dictionary` table function in the query of a view is not qualified in the stored definition
# and is resolved against the current database of the query which reads the view, not against the database owning the view.
# The dependencies must point there too, also after a metadata-only `ALTER` and after the view is moved to another database,
# so that the dictionary which is actually read cannot be dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -ue

VIEW_DB="${CLICKHOUSE_DATABASE}_view"
MOVED_DB="${CLICKHOUSE_DATABASE}_moved"
RENAMED_DB="${CLICKHOUSE_DATABASE}_renamed"

for db in "${VIEW_DB}" "${MOVED_DB}" "${RENAMED_DB}"; do
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db}"
done
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${VIEW_DB} ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${MOVED_DB} ENGINE = Atomic"

# The same name in the current database (which reads the view) and in the database of the view.
for db in "${CLICKHOUSE_DATABASE}" "${VIEW_DB}"; do
    src=$([ "${db}" = "${CLICKHOUSE_DATABASE}" ] && echo reader || echo view)
    $CLICKHOUSE_CLIENT -m -q "
        CREATE TABLE ${db}.src (id UInt64, val String) ENGINE = Memory;
        INSERT INTO ${db}.src VALUES (1, '${src}');
        CREATE DICTIONARY ${db}.d (id UInt64, val String)
            PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${db}' TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);
    "
done

$CLICKHOUSE_CLIENT -m -q "
    CREATE VIEW ${VIEW_DB}.v AS SELECT val FROM dictionary('d');
    SELECT * FROM ${VIEW_DB}.v;
"

function check()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT if(database = currentDatabase(), 'reader', 'view'), name, arraySort(dependencies_table)
        FROM system.tables
        WHERE database IN (currentDatabase(), '${VIEW_DB}') AND name = 'd'
        ORDER BY 1, 2"

    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY d SETTINGS check_referential_table_dependencies = 1" 2>&1 \
        | grep -o -m1 "HAVE_DEPENDENT_OBJECTS" || echo "DICTIONARY d dropped"
}

echo "create"
check

echo "alter"
$CLICKHOUSE_CLIENT -q "ALTER TABLE ${VIEW_DB}.v MODIFY COMMENT 'c'"
check

echo "rename table"
$CLICKHOUSE_CLIENT -q "RENAME TABLE ${VIEW_DB}.v TO ${MOVED_DB}.v"
check

echo "rename database"
$CLICKHOUSE_CLIENT -q "RENAME DATABASE ${MOVED_DB} TO ${RENAMED_DB}"
check

$CLICKHOUSE_CLIENT -q "SELECT * FROM ${RENAMED_DB}.v"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${RENAMED_DB}"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${VIEW_DB}"
