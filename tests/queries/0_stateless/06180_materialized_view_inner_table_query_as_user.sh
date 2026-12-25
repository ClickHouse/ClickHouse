#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: on this release, the entry of a `Replicated` database runs without the user (no `run_as_submitting_user`).
# `TRUNCATE` and `DROP` of a materialized view run the query for its inner table with the access rights of the user.
# The grant on the inner table itself is not required. But when the table under the inner name forwards the operation
# to another table, as an `Alias` does for `TRUNCATE`, the grant on that table is required.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06180_${CLICKHOUSE_DATABASE}"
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

    CREATE TABLE victim (id UInt32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO victim VALUES (1), (2);

    CREATE TABLE src (id UInt32) ENGINE = MergeTree ORDER BY id;
    CREATE MATERIALIZED VIEW mv_alias (id UInt32) ENGINE = MergeTree ORDER BY id AS SELECT id FROM src;
    CREATE MATERIALIZED VIEW mv_plain (id UInt32) ENGINE = MergeTree ORDER BY id AS SELECT id FROM src;
    INSERT INTO src VALUES (1), (2), (3);

    GRANT TRUNCATE, DROP VIEW ON ${CLICKHOUSE_DATABASE}.mv_alias TO $user;
    GRANT TRUNCATE, DROP VIEW ON ${CLICKHOUSE_DATABASE}.mv_plain TO $user;
"

# Put an `Alias` table in place of the inner table of the view: with the same name and, where tables have them, the same UUID.
read -r inner_name inner_uuid < <($CLICKHOUSE_CLIENT -q "
    SELECT name, uuid FROM system.tables
    WHERE database = currentDatabase()
        AND name IN ('.inner.mv_alias', '.inner_id.' || (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = 'mv_alias'))
    FORMAT TSV")
uuid_clause=""
if [ "$inner_uuid" != "00000000-0000-0000-0000-000000000000" ]; then
    uuid_clause="UUID '$inner_uuid'"
fi
$CLICKHOUSE_CLIENT -q "DROP TABLE \`$inner_name\` SYNC"
# The server warns about an explicit UUID when the database of the test is `Replicated`.
$CLICKHOUSE_CLIENT --send_logs_level=none --database_replicated_allow_explicit_uuid 1 --allow_experimental_alias_table_engine 1 -q "CREATE TABLE \`$inner_name\` $uuid_clause ENGINE = Alias(currentDatabase(), 'victim')"

echo "--- the user has no grant on the target of the alias"
result -q "TRUNCATE TABLE victim"
result -q "TRUNCATE TABLE mv_alias"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"

echo "--- the user has the grant on the target of the alias"
$CLICKHOUSE_CLIENT -q "GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.victim TO $user"
result -q "TRUNCATE TABLE mv_alias"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM victim"
$CLICKHOUSE_CLIENT -q "REVOKE TRUNCATE ON ${CLICKHOUSE_DATABASE}.victim FROM $user"

echo "--- the grant on an ordinary inner table is not required"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mv_plain"
result -q "TRUNCATE TABLE mv_plain"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mv_plain"
result -q "DROP TABLE mv_plain"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%' AND name != '$inner_name'"

echo "--- DROP of the view drops the alias and not its target"
result -q "DROP TABLE mv_alias"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('victim', 'mv_alias', '$inner_name')"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
