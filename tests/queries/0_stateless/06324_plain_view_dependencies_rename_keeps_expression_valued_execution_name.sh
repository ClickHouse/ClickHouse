#!/usr/bin/env bash
# Regression test: `RENAME TABLE` and `RENAME DATABASE` of an ordinary view must keep the binding of a `joinGet` table
# name given by an expression which depends on `currentDatabase`. The view reads the table of the database `CREATE VIEW`
# ran in, so `check_referential_table_dependencies` must keep protecting it after the renames.
#
# This is a shell test because `CREATE VIEW` has to run with another current database than the renames.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -ue

DB_READER="${CLICKHOUSE_DATABASE}_reader"
DB_OWNER="${CLICKHOUSE_DATABASE}_owner"
DB_MOVED="${CLICKHOUSE_DATABASE}_moved"
DB_RENAMED="${CLICKHOUSE_DATABASE}_renamed"

for db in "$DB_READER" "$DB_OWNER" "$DB_MOVED" "$DB_RENAMED"
do
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db}"
done

$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB_READER} ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB_OWNER} ENGINE = Atomic"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${DB_MOVED} ENGINE = Atomic"

$CLICKHOUSE_CLIENT -q "CREATE TABLE ${DB_READER}.j (id UInt64, val String) ENGINE = Join(ANY, LEFT, id)"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${DB_READER}.j VALUES (1, 'reader')"
# A table in the database of the session which renames the view, named like the other branch of the expression.
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${CLICKHOUSE_DATABASE}.unused (id UInt64, val String) ENGINE = Join(ANY, LEFT, id)"

$CLICKHOUSE_CLIENT -q "
    USE ${DB_READER};
    CREATE VIEW ${DB_OWNER}.v AS
        SELECT joinGet(if(currentDatabase() = '${DB_READER}', 'j', 'unused'), 'val', toUInt64(1)) AS val"

# The random database names are replaced by stable labels, so the reference file is deterministic.
dependents()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT concat(multiIf(database = '${DB_READER}', 'reader', 'current'), '.', name, ': ',
            toString(arraySort(arrayMap((d, t) -> concat(multiIf(d = '${DB_OWNER}', 'owner', d = '${DB_MOVED}', 'moved', d = '${DB_RENAMED}', 'renamed', d), '.', t),
                dependencies_database, dependencies_table))))
        FROM system.tables
        WHERE (database = '${DB_READER}' AND name = 'j') OR (database = '${CLICKHOUSE_DATABASE}' AND name = 'unused')
        ORDER BY database = '${DB_READER}' DESC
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
$CLICKHOUSE_CLIENT -q "RENAME TABLE ${DB_OWNER}.v TO ${DB_MOVED}.v"
dependents
echo -n 'a reader in the reader database: '
$CLICKHOUSE_CLIENT -q "USE ${DB_READER}; SELECT * FROM ${DB_MOVED}.v"
echo -n 'drop of reader.j: '
drop_is_blocked "${DB_READER}.j"

echo '-- after RENAME DATABASE'
$CLICKHOUSE_CLIENT -q "RENAME DATABASE ${DB_MOVED} TO ${DB_RENAMED}"
dependents
echo -n 'drop of reader.j: '
drop_is_blocked "${DB_READER}.j"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB_RENAMED}"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB_OWNER}"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB_READER}"
