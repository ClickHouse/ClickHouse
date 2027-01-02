#!/usr/bin/env bash
# Tags: atomic-database, no-random-detach
# Tag atomic-database: a refreshable materialized view without APPEND and with a MergeTree target needs an Atomic database.
# Tag no-random-detach: a refresh of the materialized view runs in the background and fails with `UNKNOWN_TABLE` when
#   the table it uses is detached at that moment

# A refresh of a materialized view fills a new table and exchanges it with the target table of the view.
# A user for whom a row policy restricts the rows of a table is not allowed to rename the table or to exchange it
# with another one, because a row policy belongs to the name of the table. The exchange of a refresh puts the new table
# under the same name, so the row policies apply to it as they did before, and the refresh is not refused:
# neither when a row policy restricts the rows of the target table for the user who refreshes the view,
# nor when the target table has row policies and none of them is for that user.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
reader="reader_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP ROW POLICY IF EXISTS policy_${db} ON ${db}.restricted_for_all, policy_${db} ON ${db}.restricted_for_reader;
        DROP USER IF EXISTS ${reader};
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE source (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO source VALUES (1, 'a'), (2, 'b');

    CREATE TABLE restricted_for_all (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE restricted_for_reader (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${reader} IDENTIFIED WITH no_password;
    GRANT SELECT ON ${db}.restricted_for_all TO ${reader};
    GRANT SELECT ON ${db}.restricted_for_reader TO ${reader};

    -- The rows of the first table are restricted for everyone, and so for the user who refreshes the view.
    CREATE ROW POLICY policy_${db} ON ${db}.restricted_for_all USING tenant = 'a' TO ALL;
    -- The second table has a row policy, and it is not for the user who refreshes the view.
    CREATE ROW POLICY policy_${db} ON ${db}.restricted_for_reader USING tenant = 'a' TO ${reader};

    CREATE MATERIALIZED VIEW view_for_all REFRESH EVERY 1 YEAR TO restricted_for_all EMPTY AS SELECT id, tenant FROM source;
    CREATE MATERIALIZED VIEW view_for_reader REFRESH EVERY 1 YEAR TO restricted_for_reader EMPTY AS SELECT id, tenant FROM source;
"

# Prints the name of the error, if any.
function refresh_views()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM REFRESH VIEW view_for_all;
        SYSTEM WAIT VIEW view_for_all;
        SYSTEM REFRESH VIEW view_for_reader;
        SYSTEM WAIT VIEW view_for_reader;
    " 2>&1 | grep -o -m1 -E "\([A-Z][A-Z_0-9]+\)" | head -n1
}

function show_tables()
{
    $CLICKHOUSE_CLIENT --user "${reader}" -q "
        SELECT 'restricted_for_all', id, tenant FROM restricted_for_all ORDER BY id;
        SELECT 'restricted_for_reader', id, tenant FROM restricted_for_reader ORDER BY id;
    "
    # The number of rows that the tables have, whatever the row policies are.
    $CLICKHOUSE_CLIENT -q "
        SELECT table, sum(rows) FROM system.parts
        WHERE database = currentDatabase() AND table LIKE 'restricted_for_%' AND active
        GROUP BY table ORDER BY table;
    "
}

echo "--- the views are refreshed, and the row policies apply to the new tables"
refresh_views
show_tables

echo "--- once more, with new rows"
$CLICKHOUSE_CLIENT -q "INSERT INTO source VALUES (3, 'a'), (4, 'b')"
refresh_views
show_tables

echo "--- a user for whom a row policy restricts the rows still does not exchange the table by a query"
# The user has what an exchange needs, and is not allowed to alter the row policies of the table.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE other (id UInt64, tenant String) ENGINE = MergeTree ORDER BY id;
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${db}.other TO ${reader};
    GRANT SELECT, INSERT, CREATE TABLE, DROP TABLE ON ${db}.restricted_for_all TO ${reader};
"
$CLICKHOUSE_CLIENT --user "${reader}" -q "EXCHANGE TABLES other AND restricted_for_all" 2>&1 | grep -o -m1 "because a row policy applies to it"
