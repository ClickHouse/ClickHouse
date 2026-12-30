#!/usr/bin/env bash
# Tags: zookeeper
# `TRUNCATE` and `DROP` of a materialized view run the query for its inner table with the access rights of the user,
# and the grant on the inner table itself is not required. Here the inner table is replicated,
# so the test also runs in the configurations that select only the tests with replicated tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06188_${CLICKHOUSE_DATABASE}"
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

    CREATE TABLE src (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r1') ORDER BY id;
    CREATE MATERIALIZED VIEW mv_truncate (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/mv_truncate', 'r1') ORDER BY id AS SELECT id FROM src;
    CREATE MATERIALIZED VIEW mv_drop (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/mv_drop', 'r1') ORDER BY id AS SELECT id FROM src;
    INSERT INTO src VALUES (1), (2), (3);

    GRANT TRUNCATE ON ${CLICKHOUSE_DATABASE}.mv_truncate TO $user;
    GRANT DROP VIEW ON ${CLICKHOUSE_DATABASE}.mv_drop TO $user;
"

# The name of the inner table of a view.
function inner_name()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name FROM system.tables
        WHERE database = currentDatabase()
            AND name IN ('.inner.$1', '.inner_id.' || (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = '$1'))"
}

inner_truncate=$(inner_name mv_truncate)
inner_drop=$(inner_name mv_drop)

echo "--- the user has no grants on the inner tables"
result -q "TRUNCATE TABLE \`$inner_truncate\`"
result -q "DROP TABLE \`$inner_drop\`"

echo "--- TRUNCATE of the view"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mv_truncate"
result -q "TRUNCATE TABLE mv_truncate"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mv_truncate"

echo "--- DROP of the view"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mv_drop"
result -q "DROP TABLE mv_drop"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('mv_drop', '$inner_drop')"

echo "--- the other view is not affected"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('mv_truncate', '$inner_truncate')"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
