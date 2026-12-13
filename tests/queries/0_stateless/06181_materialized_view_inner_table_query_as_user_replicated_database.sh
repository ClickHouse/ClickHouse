#!/usr/bin/env bash
# Tags: zookeeper
# In a `Replicated` database the entry of a `TRUNCATE` or `DROP` runs on the initiator with the access rights of the user.
# So a table that forwards `TRUNCATE` to another table, as an `Alias` does, requires the grant on that table,
# also when it stands in place of the inner table of a materialized view.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}_replicated"
user="user_06181_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password"

# Prints the error code of a query, or OK.
function result()
{
    local out
    if out=$($user_client --send_logs_level=none "$@" 2>&1); then
        echo "OK"
    else
        echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1
    fi
}

$CLICKHOUSE_CLIENT --multiline --distributed_ddl_output_mode none -q "
    DROP DATABASE IF EXISTS $db SYNC;
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';

    CREATE TABLE victim (id UInt32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO victim VALUES (1), (2);

    CREATE DATABASE $db ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/$db', 's1', 'r1');
    CREATE TABLE $db.src (id UInt32) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE $db.plain (id UInt32) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE $db.alias ENGINE = Alias('${CLICKHOUSE_DATABASE}', 'victim');
    CREATE MATERIALIZED VIEW $db.mv_alias (id UInt32) ENGINE = MergeTree ORDER BY id AS SELECT id FROM $db.src;
    CREATE MATERIALIZED VIEW $db.mv_plain (id UInt32) ENGINE = MergeTree ORDER BY id AS SELECT id FROM $db.src;
    INSERT INTO $db.src VALUES (1), (2), (3);
    INSERT INTO $db.plain VALUES (1), (2), (3);

    GRANT TRUNCATE ON $db.* TO $user;
"

# Put an `Alias` table in place of the inner table of the view: with the same name and the same UUID.
read -r inner_name inner_uuid < <($CLICKHOUSE_CLIENT -q "
    SELECT name, uuid FROM system.tables
    WHERE database = '$db' AND name = '.inner_id.' || (SELECT toString(uuid) FROM system.tables WHERE database = '$db' AND name = 'mv_alias')
    FORMAT TSV")
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode none -q "DROP TABLE $db.\`$inner_name\` SYNC"
# The server warns about an explicit UUID in a `Replicated` database.
$CLICKHOUSE_CLIENT --send_logs_level=none --distributed_ddl_output_mode none --database_replicated_allow_explicit_uuid 1 -q "
    CREATE TABLE $db.\`$inner_name\` UUID '$inner_uuid' ENGINE = Alias('${CLICKHOUSE_DATABASE}', 'victim')"

echo "--- the user has no grant on the target of the alias"
result -q "TRUNCATE TABLE $db.alias"
result -q "TRUNCATE TABLE $db.mv_alias"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"

echo "--- the grant on an ordinary table and on an ordinary inner table"
result -q "TRUNCATE TABLE $db.plain"
result -q "TRUNCATE TABLE $db.mv_plain"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM $db.plain"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM $db.mv_plain"

echo "--- the user has the grant on the target of the alias"
$CLICKHOUSE_CLIENT -q "GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.victim TO $user"
result -q "TRUNCATE TABLE $db.mv_alias"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"
$CLICKHOUSE_CLIENT -q "INSERT INTO victim VALUES (1), (2)"
result -q "TRUNCATE TABLE $db.alias"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"

echo "--- DROP runs as the user, and the inner table is dropped without a grant on it"
$CLICKHOUSE_CLIENT -q "GRANT DROP VIEW ON $db.mv_plain TO $user"
result --distributed_ddl_output_mode none -q "DROP TABLE $db.src"
result --distributed_ddl_output_mode none -q "DROP TABLE $db.mv_plain SYNC"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = '$db' AND (name = 'mv_plain' OR name LIKE '.inner%') AND name != '$inner_name'"

$CLICKHOUSE_CLIENT --multiline --distributed_ddl_output_mode none -q "
    DROP DATABASE $db SYNC;
    DROP USER $user;
"
