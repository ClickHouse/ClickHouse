#!/usr/bin/env bash

# Reading the `_partition_value` virtual column requires `SELECT` on the columns of the partition key,
# also through an `Alias` table, a `Merge` table and a materialized view.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
u_revoke="u_revoke_06137_${db}"
u_list="u_list_06137_${db}"
u_full="u_full_06137_${db}"
u_grant="u_grant_06137_${db}"
u_view="u_view_06137_${db}"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $u_revoke, $u_list, $u_full, $u_grant, $u_view"

$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE orders (id UInt32, item String, amount UInt32, customer String) ENGINE = MergeTree PARTITION BY customer ORDER BY id;
CREATE TABLE orders_multi (d Date, customer String, x UInt32) ENGINE = MergeTree PARTITION BY (toYYYYMM(d), customer) ORDER BY x;
CREATE TABLE orders_alias ENGINE = Alias('$db', 'orders');
CREATE MATERIALIZED VIEW orders_mv ENGINE = MergeTree PARTITION BY customer ORDER BY id AS SELECT * FROM orders;
CREATE TABLE orders_target (id UInt32, item String, amount UInt32, customer String) ENGINE = MergeTree PARTITION BY customer ORDER BY id;
CREATE MATERIALIZED VIEW orders_rmv REFRESH EVERY 1 YEAR APPEND TO orders_target EMPTY AS SELECT * FROM orders;
CREATE TABLE orders_merge ENGINE = Merge(currentDatabase(), '^orders\$');
CREATE TABLE aorders_plain (id UInt32, item String, amount UInt32, customer String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE orders_merge_shadow (_partition_value Tuple(String)) ENGINE = Merge(currentDatabase(), '^(aorders_plain|orders)\$');
CREATE TABLE orders_buffer (_partition_value Tuple(String)) ENGINE = Buffer(currentDatabase(), orders, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
INSERT INTO orders VALUES (1, 'laptop', 1200, 'ACME Corp'), (2, 'phone', 800, 'Globex Inc'), (3, 'desk', 300, 'ACME Corp');
INSERT INTO orders_multi VALUES ('2026-01-01', 'ACME Corp', 1);

CREATE USER $u_revoke;
GRANT SELECT ON $db.orders TO $u_revoke;
REVOKE SELECT(customer) ON $db.orders FROM $u_revoke;
GRANT ALTER ADD PROJECTION ON $db.orders TO $u_revoke;
GRANT SELECT ON $db.orders_multi TO $u_revoke;
REVOKE SELECT(d) ON $db.orders_multi FROM $u_revoke;
GRANT SELECT ON $db.orders_alias TO $u_revoke;
GRANT SELECT ON $db.orders_merge TO $u_revoke;
GRANT SELECT ON $db.orders_merge_shadow TO $u_revoke;
GRANT SELECT ON $db.aorders_plain TO $u_revoke;
GRANT SELECT ON $db.orders_buffer TO $u_revoke;
GRANT SELECT ON $db.orders_mv TO $u_revoke;
REVOKE SELECT(customer) ON $db.orders_mv FROM $u_revoke;
GRANT SELECT ON $db.orders_rmv TO $u_revoke;
REVOKE SELECT(customer) ON $db.orders_rmv FROM $u_revoke;

CREATE USER $u_list;
GRANT SELECT(id, item, amount) ON $db.orders TO $u_list;

CREATE USER $u_full;
GRANT SELECT ON $db.orders TO $u_full;
GRANT ALTER ADD PROJECTION ON $db.orders TO $u_full;
GRANT SELECT ON $db.orders_merge TO $u_full;
GRANT SELECT ON $db.orders_mv TO $u_full;

CREATE USER $u_grant;
GRANT SELECT(id, _partition_value) ON $db.orders TO $u_grant;

CREATE USER $u_view;
GRANT SELECT ON $db.orders_mv TO $u_view;
GRANT SELECT ON $db.orders TO $u_view;
REVOKE SELECT(customer) ON $db.orders FROM $u_view;
"

# Print the rows of the query (OK when there are none), or ACCESS_DENIED.
run()
{
    local label="$1" user="$2" query="$3" out
    echo "=== $label"
    if out=$($CLICKHOUSE_CLIENT --user "$user" -q "$query" 2>&1); then
        echo "${out:-OK}"
    elif grep -q 'ACCESS_DENIED' <<< "$out"; then
        echo 'ACCESS_DENIED'
    else
        echo "$out"
    fi
}

# Like `run`, for several statements in one session; prints OK instead of the output, which depends on the build.
run_session()
{
    local label="$1" user="$2" query="$3" out
    echo "=== $label"
    if out=$($CLICKHOUSE_CLIENT --user "$user" -n -q "$query" 2>&1); then
        echo 'OK'
    elif grep -q 'ACCESS_DENIED' <<< "$out"; then
        echo 'ACCESS_DENIED'
    else
        echo "$out"
    fi
}

whatif="CREATE HYPOTHETICAL PROJECTION p_pv ON orders (SELECT _partition_value, count() GROUP BY _partition_value);
EXPLAIN WHATIF SELECT count() FROM orders SETTINGS optimize_trivial_count_query = 0, optimize_use_implicit_projections = 0, optimize_use_projections = 1, optimize_read_in_order = 1, prefer_optimize_projection = 0"

run "revoked column" "$u_revoke" "SELECT customer FROM orders ORDER BY id"
run "revoked column through _partition_value" "$u_revoke" "SELECT id, _partition_value.1 FROM orders ORDER BY id"
run "revoked column through _partition_value in WHERE" "$u_revoke" "SELECT groupArray(item) FROM orders WHERE _partition_value.1 = 'ACME Corp'"
run "revoked column through _partition_value in indexHint" "$u_revoke" "SELECT count() FROM orders WHERE indexHint(_partition_value.1 = 'ACME Corp')"
run "other columns" "$u_revoke" "SELECT id, item, amount FROM orders ORDER BY id"
run "other virtual columns" "$u_revoke" "SELECT count() FROM orders WHERE _part_offset >= 0"
run "partition key expression over a revoked column" "$u_revoke" "SELECT _partition_value.2 FROM orders_multi"
run "through Alias" "$u_revoke" "SELECT _partition_value.1 FROM orders_alias"
run "through Merge" "$u_revoke" "SELECT _partition_value.1 FROM orders_merge"
run "through Merge declaring _partition_value as a column" "$u_revoke" "SELECT _partition_value.1 FROM orders_merge_shadow SETTINGS optimize_functions_to_subcolumns = 0"
run "through Buffer declaring _partition_value as a column" "$u_revoke" "SELECT _partition_value FROM orders_buffer FORMAT Null"
run "through a materialized view" "$u_revoke" "SELECT _partition_value.1 FROM orders_mv"
run "through a refreshable materialized view" "$u_revoke" "SELECT _partition_value.1 FROM orders_rmv"
run "allow-list without the column" "$u_list" "SELECT id, _partition_value.1 FROM orders ORDER BY id"
run "table-level grant" "$u_full" "SELECT id, _partition_value.1 FROM orders ORDER BY id"
run "table-level grant through Merge" "$u_full" "SELECT _partition_value.1 AS c FROM orders_merge ORDER BY c"
run "table-level grant through a materialized view" "$u_full" "SELECT _partition_value FROM orders_mv FORMAT Null"
run "grant on _partition_value alone" "$u_grant" "SELECT id, _partition_value.1 FROM orders ORDER BY id"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(customer) ON $db.orders TO $u_grant"
run "grant on _partition_value and the column" "$u_grant" "SELECT id, _partition_value.1 FROM orders ORDER BY id"
run_session "revoked column through a hypothetical projection over _partition_value" "$u_revoke" "$whatif"
run_session "table-level grant through a hypothetical projection over _partition_value" "$u_full" "$whatif"
run "revoked source column through a materialized view" "$u_view" "SELECT customer FROM orders_mv ORDER BY customer"
run "revoked source column through _partition_value of a materialized view" "$u_view" "SELECT _partition_value.1 AS c FROM orders_mv ORDER BY c"

$CLICKHOUSE_CLIENT -q "DROP USER $u_revoke, $u_list, $u_full, $u_grant, $u_view"
