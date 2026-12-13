#!/usr/bin/env bash
# Regression test: `RENAME TABLE` and `RENAME DATABASE` of an ordinary view must keep the binding of the names which
# are resolved in the context of the query that reads the view (here the table argument of `joinGet` and a bare call
# of a parameterized view). The binding is chosen by `CREATE VIEW` from its current database. The session which
# renames the view has another current database, and the names must not be rebound to it, otherwise
# `check_referential_table_dependencies` stops protecting the table which the view still reads.
#
# This is a shell test because `CREATE VIEW` has to run with another current database than the renames.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -ue

DB_READER="${CLICKHOUSE_DATABASE}_reader"
DB_VIEW_1="${CLICKHOUSE_DATABASE}_view_1"
DB_VIEW_2="${CLICKHOUSE_DATABASE}_view_2"
DB_VIEW_3="${CLICKHOUSE_DATABASE}_view_3"

for db in "$DB_READER" "$DB_VIEW_1" "$DB_VIEW_2" "$DB_VIEW_3"
do
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db}"
done

$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB_READER} ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB_VIEW_1} ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB_VIEW_2} ENGINE = Atomic"

# Tables with the same names in the database of the session which renames the view and in the target database,
# so a wrong binding would point to an existing table.
for db in "$DB_READER" "$CLICKHOUSE_DATABASE" "$DB_VIEW_2"
do
    $CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.j (id UInt64, val String) ENGINE = Join(ANY, LEFT, id)"
    $CLICKHOUSE_CLIENT -q "CREATE VIEW ${db}.pv AS SELECT {id:UInt64} AS id"
done
$CLICKHOUSE_CLIENT -q "INSERT INTO ${DB_READER}.j VALUES (1, 'reader')"

$CLICKHOUSE_CLIENT -q "
    USE ${DB_READER};
    CREATE VIEW ${DB_VIEW_1}.v AS SELECT joinGet(concat('', 'j'), 'val', toUInt64(1)) AS val, id FROM pv(id = 1)"

# The random database names are replaced by stable labels, so the reference file is deterministic.
dependents()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT concat(multiIf(database = '${DB_READER}', 'reader', database = '${DB_VIEW_2}', 'view_2', 'current'), '.', name, ': ',
            toString(arraySort(arrayMap((d, t) -> concat(multiIf(d = '${DB_VIEW_1}', 'view_1', d = '${DB_VIEW_2}', 'view_2', d = '${DB_VIEW_3}', 'view_3', d), '.', t),
                dependencies_database, dependencies_table))))
        FROM system.tables
        WHERE database IN ('${DB_READER}', '${CLICKHOUSE_DATABASE}', '${DB_VIEW_2}') AND name IN ('j', 'pv')
        ORDER BY database = '${DB_READER}' DESC, database = '${DB_VIEW_2}' DESC, name
        FORMAT TSVRaw"
}

# `check_referential_table_dependencies` is off by default, so ask for the check explicitly.
# The whole client output is captured, so a failing DROP does not leak to stderr.
drop_is_blocked()
{
    local output
    output=$($CLICKHOUSE_CLIENT --check_referential_table_dependencies=1 -q "DROP TABLE $1" 2>&1 || true)
    case "$output" in
        *HAVE_DEPENDENT_OBJECTS*) echo 'blocked' ;;
        '')                       echo 'DROPPED' ;;
        *)                        echo "unexpected: $output" ;;
    esac
}

echo '-- after CREATE VIEW'
dependents

echo '-- after RENAME TABLE to another database'
$CLICKHOUSE_CLIENT -q "RENAME TABLE ${DB_VIEW_1}.v TO ${DB_VIEW_2}.v"
dependents
echo -n 'a reader in the reader database: '
$CLICKHOUSE_CLIENT -q "USE ${DB_READER}; SELECT * FROM ${DB_VIEW_2}.v"
echo -n 'drop of reader.j: '
drop_is_blocked "${DB_READER}.j"
echo -n 'drop of reader.pv: '
drop_is_blocked "${DB_READER}.pv"

echo '-- after RENAME DATABASE'
$CLICKHOUSE_CLIENT -q "RENAME DATABASE ${DB_VIEW_2} TO ${DB_VIEW_3}"
$CLICKHOUSE_CLIENT -q "
    SELECT concat(multiIf(database = '${DB_READER}', 'reader', 'current'), '.', name, ': ',
        toString(arraySort(arrayMap((d, t) -> concat(multiIf(d = '${DB_VIEW_3}', 'view_3', d), '.', t), dependencies_database, dependencies_table))))
    FROM system.tables
    WHERE database IN ('${DB_READER}', '${CLICKHOUSE_DATABASE}') AND name IN ('j', 'pv')
    ORDER BY database = '${DB_READER}' DESC, name
    FORMAT TSVRaw"
echo -n 'drop of reader.j: '
drop_is_blocked "${DB_READER}.j"
echo -n 'drop of reader.pv: '
drop_is_blocked "${DB_READER}.pv"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB_VIEW_3}"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB_VIEW_1}"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB_READER}"
