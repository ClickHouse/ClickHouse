#!/usr/bin/env bash
# Tags: zookeeper
# `TRUNCATE` of a materialized view runs the query for its inner table with the access rights of the user.
# When the table under the inner name forwards the operation to another table, as an `Alias` does for `TRUNCATE`,
# the grant on that table is required. Here the tables are replicated,
# so the test also runs in the configurations that select only the tests with replicated tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06189_${CLICKHOUSE_DATABASE}"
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

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';

    CREATE TABLE victim (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/victim', 'r1') ORDER BY id;
    INSERT INTO victim VALUES (1), (2);

    CREATE TABLE src (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r1') ORDER BY id;
    CREATE MATERIALIZED VIEW mv (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/mv', 'r1') ORDER BY id AS SELECT id FROM src;

    GRANT TRUNCATE, DROP VIEW ON ${CLICKHOUSE_DATABASE}.mv TO $user;
"

# Put an `Alias` table in place of the inner table of the view: with the same name and, where tables have them, the same UUID.
read -r inner_name inner_uuid < <($CLICKHOUSE_CLIENT -q "
    SELECT name, uuid FROM system.tables
    WHERE database = currentDatabase()
        AND name IN ('.inner.mv', '.inner_id.' || (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'mv'))
    FORMAT TSV")
uuid_clause=""
if [ "$inner_uuid" != "00000000-0000-0000-0000-000000000000" ]; then
    uuid_clause="UUID '$inner_uuid'"
fi
$CLICKHOUSE_CLIENT -q "DROP TABLE \`$inner_name\` SYNC"
# The server warns about an explicit UUID when the database of the test is `Replicated`.
$CLICKHOUSE_CLIENT --send_logs_level=none --database_replicated_allow_explicit_uuid 1 -q "CREATE TABLE \`$inner_name\` $uuid_clause ENGINE = Alias(currentDatabase(), 'victim')"

echo "--- the user has no grant on the target of the alias"
result -q "TRUNCATE TABLE victim"
result -q "TRUNCATE TABLE mv"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"

echo "--- the user has the grant on the target of the alias"
$CLICKHOUSE_CLIENT -q "GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.victim TO $user"
result -q "TRUNCATE TABLE mv"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"
$CLICKHOUSE_CLIENT -q "REVOKE TRUNCATE ON ${CLICKHOUSE_DATABASE}.victim FROM $user"

echo "--- DROP of the view drops the alias and not its target"
result -q "DROP TABLE mv"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('victim', 'mv', '$inner_name')"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
