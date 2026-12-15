#!/usr/bin/env bash
# Tags: shard

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Users are server-global, so their names carry the test database: the flaky check runs copies of this test concurrently.
db="${CLICKHOUSE_DATABASE}"
ro="ro_${db}"
pinned="pinned_${db}"
ro_final="ro_final_${db}"
prof="prof_${db}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro, $pinned, $ro_final, $prof;
    CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t VALUES (1), (2), (3);
    CREATE TABLE r (k UInt64, v UInt64) ENGINE = ReplacingMergeTree ORDER BY k;
    SYSTEM STOP MERGES r;
    INSERT INTO r VALUES (1, 1);
    INSERT INTO r VALUES (1, 2);
    CREATE TABLE hidden (k UInt64) ENGINE = MergeTree ORDER BY k;
    CREATE USER $ro IDENTIFIED WITH no_password SETTINGS readonly = 1;
    CREATE USER $pinned IDENTIFIED WITH no_password SETTINGS additional_table_filters = '{''$db.t'':''k = 2''}' CONST;
    CREATE USER $ro_final IDENTIFIED WITH no_password SETTINGS readonly = 1, final = 1;
    CREATE USER $prof IDENTIFIED WITH no_password SETTINGS final = 1;
    GRANT SELECT ON $db.t TO $ro, $pinned, $ro_final;
    GRANT SELECT ON $db.r TO $ro, $pinned, $ro_final;
    GRANT REMOTE ON *.* TO $prof;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $prof;"

# 127.0.0.2 is not a local address, so the server receives these queries as secondary queries of the user named in `remote`.
# A shipped query plan is another path, so `serialize_query_plan` is pinned.
echo "-- the remote user can change the settings: they apply"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t) SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}"
$CLICKHOUSE_CLIENT -q "SELECT v FROM remote('127.0.0.2', $db.r) SETTINGS serialize_query_plan = 0, final = 1"

echo "-- a readonly remote user: additional_table_filters and final apply, as WHERE and FINAL in its own query would"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}"
$CLICKHOUSE_CLIENT -q "SELECT v FROM remote('127.0.0.2', $db.r, '$ro', '') SETTINGS serialize_query_plan = 0, final = 1"

echo "-- the same through the Remote table engine"
$CLICKHOUSE_CLIENT -q "CREATE TABLE rt ENGINE = Remote('127.0.0.2', $db, t, '$ro', '')"
$CLICKHOUSE_CLIENT -q "SELECT k FROM rt SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}"

echo "-- final = 1 in the profile of the querying user"
$CLICKHOUSE_CLIENT --user "$prof" -q "SELECT v FROM remote('127.0.0.2', $db.r, '$ro', '') SETTINGS serialize_query_plan = 0"
$CLICKHOUSE_CLIENT --user "$prof" -q "SELECT count() FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS serialize_query_plan = 0"

echo "-- the filter is checked with the grants of the remote user"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k IN (SELECT k FROM $db.hidden)'}" 2>&1 | grep -o -m1 "necessary to have the grant SELECT ON $db.hidden" | sed "s/ $db\./ /"

echo "-- the other settings fail on a readonly remote user instead of being ignored"
for setting in "apply_deleted_mask = 0" "apply_mutations_on_fly = 1" "apply_patch_parts = 0" "apply_prewhere_after_final = 1" "apply_row_policy_after_final = 0"; do
    $CLICKHOUSE_CLIENT -q "SELECT v FROM remote('127.0.0.2', $db.r, '$ro', '') SETTINGS serialize_query_plan = 0, $setting" 2>&1 | grep -o -m1 "Cannot modify '[a-z_]*' setting in readonly mode"
done

echo "-- the remote user has its own value, which the passed one would replace: the query fails"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$pinned', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 1'}" 2>&1 | grep -o -m1 "Setting additional_table_filters should not be changed"
$CLICKHOUSE_CLIENT -q "SELECT v FROM remote('127.0.0.2', $db.r, '$ro_final', '') SETTINGS serialize_query_plan = 0, final = 0" 2>&1 | grep -o -m1 "Cannot modify 'final' setting in readonly mode"

echo "-- a passed value equal to the current one is not a change"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS serialize_query_plan = 0, apply_deleted_mask = 1"

echo "-- a passed value that starts with the own value keeps it, the first entry that matches a table is used"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$pinned', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': 'k = 2', '$db.t': '1'}"
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.t, '$pinned', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.t': '1', '$db.t': 'k = 2'}" 2>&1 | grep -o -m1 "Setting additional_table_filters should not be changed"

echo "-- a readonly user with additional_table_filters in its profile reads a Distributed table, the shards run the query as the same user"
ro_atf="ro_atf_${db}"
$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro_atf;
    CREATE USER $ro_atf IDENTIFIED WITH no_password
        SETTINGS readonly = 1, prefer_localhost_replica = 0, serialize_query_plan = 0, additional_table_filters = '{''$db.dist'':''k = 1''}';
    GRANT SELECT ON $db.* TO $ro_atf;
    CREATE TABLE dist AS t ENGINE = Distributed(test_cluster_interserver_secret, $db, t);"
# Without the random settings of CLICKHOUSE_CLIENT, which a readonly user cannot set.
${CLICKHOUSE_CLIENT_BINARY} --host "$CLICKHOUSE_HOST" --port "$CLICKHOUSE_PORT_TCP" --database "$db" --user "$ro_atf" -q "SELECT k FROM dist ORDER BY k"
$CLICKHOUSE_CLIENT -q "DROP USER $ro_atf"

echo "-- the remote user reads a Distributed table over a table it cannot read: an entry for that table does not cancel its own filter"
ro_dist="ro_dist_${db}"
$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro_dist;
    CREATE USER $ro_dist IDENTIFIED WITH no_password
        SETTINGS readonly = 1, prefer_localhost_replica = 0, serialize_query_plan = 0, additional_table_filters = '{''$db.dist2'':''k = 1''}' CONST;
    CREATE TABLE dist2 AS t ENGINE = Distributed(test_shard_localhost, $db, t);
    GRANT SELECT ON $db.dist2 TO $ro_dist;"
for entry in "'t': '1'" "'$db.t': '1'" "'$db.t': 'k = 2'"; do
    $CLICKHOUSE_CLIENT -q "SELECT arraySort(groupArray(k)) FROM remote('127.0.0.2', $db.dist2, '$ro_dist', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.dist2': 'k = 1', $entry}"
done
$CLICKHOUSE_CLIENT -q "DROP USER $ro_dist"

echo "-- the remote user cannot set additional_table_filters: its filters for a table that it does not read do not reach the shard user"
proxy="proxy_${db}"
$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $proxy;
    CREATE USER $proxy IDENTIFIED WITH no_password SETTINGS readonly = 1, prefer_localhost_replica = 0, serialize_query_plan = 0;
    CREATE TABLE t5 (k UInt64, hidden UInt8) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t5 VALUES (1, 0), (2, 1), (3, 0);
    CREATE TABLE dist5 AS t5 ENGINE = Distributed(test_shard_localhost, $db, t5);
    GRANT SELECT(k), SHOW COLUMNS ON $db.dist5 TO $proxy;"
for entry in "'$db.t5': 'hidden = 1'" "'$db.dist5': 'k = 2'"; do
    $CLICKHOUSE_CLIENT -q "SELECT arraySort(groupArray(k)) FROM remote('127.0.0.2', $db.dist5, '$proxy', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {$entry}"
done
$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', $db.dist5, '$proxy', '') SETTINGS serialize_query_plan = 0, additional_table_filters = {'$db.dist5': 'hidden = 1'}" 2>&1 | grep -o -m1 "necessary to have the grant SELECT(hidden) ON $db.dist5" | sed "s/ $db\./ /"
$CLICKHOUSE_CLIENT -q "DROP USER $proxy"

echo "-- a readonly user with two entries in its profile reads a Distributed table, the shards run the query as the same user"
ro_atf2="ro_atf2_${db}"
$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro_atf2;
    CREATE USER $ro_atf2 IDENTIFIED WITH no_password
        SETTINGS readonly = 1, prefer_localhost_replica = 0, serialize_query_plan = 0, additional_table_filters = '{''$db.dist'':''k = 1'', ''t'':''k = 1''}';
    GRANT SELECT ON $db.* TO $ro_atf2;"
${CLICKHOUSE_CLIENT_BINARY} --host "$CLICKHOUSE_HOST" --port "$CLICKHOUSE_PORT_TCP" --database "$db" --user "$ro_atf2" -q "SELECT k FROM dist ORDER BY k"
$CLICKHOUSE_CLIENT -q "DROP USER $ro_atf2"

$CLICKHOUSE_CLIENT -q "DROP USER $ro, $pinned, $ro_final, $prof"
