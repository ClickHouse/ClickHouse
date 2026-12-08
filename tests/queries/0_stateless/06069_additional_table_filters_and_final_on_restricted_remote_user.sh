#!/usr/bin/env bash
# Tags: shard

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Users are server-global, so their names carry the test database: the flaky check runs copies of this test concurrently.
db="${CLICKHOUSE_DATABASE}"
ro="ro_${db}"
pinned="pinned_${db}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro, $pinned;
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t VALUES (1), (2), (3);
    CREATE TABLE r (k UInt64, v UInt64) ENGINE = ReplacingMergeTree ORDER BY k;
    INSERT INTO r VALUES (1, 1);
    INSERT INTO r VALUES (1, 2);
    CREATE USER $ro IDENTIFIED WITH no_password SETTINGS readonly = 1;
    CREATE USER $pinned IDENTIFIED WITH no_password SETTINGS additional_table_filters = '{''$db.t'':''k = 2''}' CONST;
    GRANT SELECT ON $db.* TO $ro, $pinned;"

# 127.0.0.2 is not a local address, so the server receives these queries as secondary queries of the user named in `remote`.
# A shipped query plan is another path, so `serialize_query_plan` is pinned.
echo "-- the remote user can change the settings: they apply"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t) SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}"
$CLICKHOUSE_CLIENT -q "SELECT v FROM remote('127.0.0.2', $db.r) SETTINGS serialize_query_plan = 0, final = 1"

echo "-- a readonly remote user: the query fails instead of ignoring them"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}" 2>&1 | grep -o -m1 "Cannot modify 'additional_table_filters' setting in readonly mode"
$CLICKHOUSE_CLIENT -q "SELECT v FROM remote('127.0.0.2', $db.r, '$ro', '') SETTINGS serialize_query_plan = 0, final = 1" 2>&1 | grep -o -m1 "Cannot modify 'final' setting in readonly mode"

echo "-- a CONST constraint on the remote user: the same"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$pinned', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}" 2>&1 | grep -o -m1 "Setting additional_table_filters should not be changed"

echo "-- a passed value equal to the current one is not a change"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS serialize_query_plan = 0, final = 0"

$CLICKHOUSE_CLIENT -q "DROP USER $ro, $pinned"
