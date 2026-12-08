#!/usr/bin/env bash
# Tags: no-replicated-database, no-shared-merge-tree
# no-replicated-database: the database engine is replaced, which drops the `lazy_load_tables` setting.
# no-shared-merge-tree: the table engine is replaced.

# A global `SYSTEM STOP MERGES` takes a lock on the target of an `Alias` under the key of the alias as well.
# If the alias is dropped before `SYSTEM START MERGES`, that lock must be released too, whether the target
# was loaded at the time of `SYSTEM STOP` or not. The commands are run by a user who has the right only on
# the tables of this test, so that they do not affect other tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="user_${CLICKHOUSE_DATABASE}"

function run()
{
    local db="${CLICKHOUSE_DATABASE}_$1"
    local lazy=$2

    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS \`$db\` SYNC"
    $CLICKHOUSE_CLIENT -m -q "
        SET allow_experimental_alias_table_engine = 1;
        CREATE DATABASE \`$db\` ENGINE = Atomic SETTINGS lazy_load_tables = $lazy;
        CREATE TABLE \`$db\`.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS merge_selector_algorithm = 'Manual';
        CREATE TABLE \`$db\`.a ENGINE = Alias(\`$db\`, t);
        INSERT INTO \`$db\`.t VALUES (1);
        INSERT INTO \`$db\`.t VALUES (2);
        GRANT SYSTEM MERGES ON \`$db\`.* TO \`$USER\`;
        DETACH DATABASE \`$db\` SYNC;
        ATTACH DATABASE \`$db\`;
    "

    echo "lazy_load_tables = $lazy"
    $CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM STOP MERGES"
    $CLICKHOUSE_CLIENT -q "DROP TABLE \`$db\`.a SYNC"
    $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$db\`.t FINAL" 2>&1 | grep -o -m1 'ABORTED'
    $CLICKHOUSE_CLIENT --user "$USER" -q "SYSTEM START MERGES"
    $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE \`$db\`.t FINAL"
    $CLICKHOUSE_CLIENT -q "SELECT 'parts', count() FROM system.parts WHERE database = '$db' AND table = 't' AND active"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE \`$db\` SYNC"
}

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS \`$USER\`"
$CLICKHOUSE_CLIENT -q "CREATE USER \`$USER\` IDENTIFIED WITH no_password"
trap '$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS \`$USER\`"' EXIT

run eager 0
run lazy 1
