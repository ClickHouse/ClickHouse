#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: on this release, the entry of a `Replicated` database runs without the user (no `run_as_submitting_user`).
# `TRUNCATE` of a `TimeSeries` table truncates its inner tables one by one, with the access rights of the user.
# The grant on an inner table itself is not required. But when the table under the inner name forwards the operation
# to another table, as an `Alias` does, the grant on that table is required, and it is checked for all the inner tables
# before the first of them is truncated: a query that is refused changes nothing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06187_${CLICKHOUSE_DATABASE}"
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

# Prints the name and the UUID of the inner table of the given kind.
function inner_table()
{
    $CLICKHOUSE_CLIENT -q "SELECT name, uuid FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner%.$1.%' FORMAT TSV"
}

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';

    CREATE TABLE victim (id UInt32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO victim VALUES (1), (2);
    CREATE TABLE middle (id UInt32) ENGINE = MergeTree ORDER BY id;

    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries;

    GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.ts TO $user;
"

read -r data_name _ < <(inner_table data)
read -r tags_name _ < <(inner_table tags)

# On this release, a `TimeSeries` table accepts no plain `INSERT`, so the rows are inserted into its inner tables.
$CLICKHOUSE_CLIENT --multiline -q "
    INSERT INTO \`$data_name\` (id, timestamp, value) VALUES ('00000000-0000-0000-0000-000000000001', now64(3), 1);
    INSERT INTO \`$tags_name\` (id, metric_name, tags) VALUES ('00000000-0000-0000-0000-000000000001', 'm', map('a', 'b'));
"

function rows()
{
    $CLICKHOUSE_CLIENT --multiline -q "
        SELECT 'data', count() FROM \`$data_name\`;
        SELECT 'tags', count() FROM \`$tags_name\`;
        SELECT 'victim', count() FROM victim;
    "
}

# Put an `Alias` table in place of the inner table that is truncated last: with the same name and, where tables have them, the same UUID.
read -r inner_name inner_uuid < <(inner_table metrics)
uuid_clause=""
if [ "$inner_uuid" != "00000000-0000-0000-0000-000000000000" ]; then
    uuid_clause="UUID '$inner_uuid'"
fi
$CLICKHOUSE_CLIENT -q "DROP TABLE \`$inner_name\` SYNC"
# The server warns about an explicit UUID when the database of the test is `Replicated`.
$CLICKHOUSE_CLIENT --send_logs_level=none --database_replicated_allow_explicit_uuid 1 --allow_experimental_alias_table_engine 1 -q "CREATE TABLE \`$inner_name\` $uuid_clause ENGINE = Alias(currentDatabase(), 'middle')"
# The alias leads to the table `victim` in two steps. An `Alias` of an `Alias` cannot be created, but the target of an `Alias` can become one.
$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE middle SYNC;
    SET allow_experimental_alias_table_engine = 1;
    CREATE TABLE middle ENGINE = Alias(currentDatabase(), 'victim');
"

echo "--- the user has no grant on the tables behind the alias"
result -q "TRUNCATE TABLE ts"
rows

echo "--- the user has the grant on the first of the tables behind the alias only"
$CLICKHOUSE_CLIENT -q "GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.middle TO $user"
result -q "TRUNCATE TABLE ts"
rows

echo "--- the user has the grants on all the tables behind the alias"
$CLICKHOUSE_CLIENT -q "GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.victim TO $user"
result -q "TRUNCATE TABLE ts"
rows

$CLICKHOUSE_CLIENT -q "DROP USER $user"
