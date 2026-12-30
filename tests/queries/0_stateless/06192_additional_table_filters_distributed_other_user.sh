#!/usr/bin/env bash
# Tags: shard

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Without the interserver secret the shards of a Distributed table run the query as the user of the
# cluster configuration (or of the stored credentials), so they must receive only the
# additional_table_filters entry that the initiator checked against the reader's grants.

DB=${CLICKHOUSE_DATABASE}
REMOTE_DB="${CLICKHOUSE_DATABASE}_remote"
u="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -n -q "
DROP USER IF EXISTS $u;
DROP DATABASE IF EXISTS $REMOTE_DB;

CREATE TABLE t (k UInt64, hidden UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO t VALUES (1, 0), (2, 1), (3, 0);
CREATE TABLE d AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), t);
CREATE TABLE d2 AS t ENGINE = Distributed(test_shard_localhost, currentDatabase(), d);
CREATE TABLE ds AS t ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), t);
CREATE TABLE r (k UInt64, hidden UInt8) ENGINE = Remote('127.0.0.2', currentDatabase(), t, 'default', '');
CREATE TABLE xr AS remote('127.0.0.2', currentDatabase(), t);
CREATE DATABASE $REMOTE_DB ENGINE = Remote('127.0.0.2', '$DB', 'default', '');
CREATE TABLE a ENGINE = Alias(d);

CREATE USER $u IDENTIFIED WITH no_password;
GRANT SELECT(k), SHOW COLUMNS ON $DB.d TO $u;
GRANT SELECT(k), SHOW COLUMNS ON $DB.d2 TO $u;
GRANT SELECT(k), SHOW COLUMNS ON $DB.a TO $u;
GRANT SELECT(k), SHOW COLUMNS ON $DB.ds TO $u;
GRANT SELECT(k), SHOW COLUMNS ON $DB.r TO $u;
GRANT SELECT(k), SHOW COLUMNS ON $DB.xr TO $u;
GRANT SELECT(k), SHOW COLUMNS ON $REMOTE_DB.t TO $u;
GRANT SELECT(k) ON $DB.t TO $u;
GRANT REMOTE, CREATE TEMPORARY TABLE ON *.* TO $u;
"

# With a local shard or a serialized query plan the read runs as the reader, which needs SELECT on t.
PINS="prefer_localhost_replica = 0, serialize_query_plan = 0"
F="additional_table_filters = {'$DB.t': 'hidden = 1'}"

# Every case is a separate query over HTTP; print the result, or the error code name from the trailing (CODE_NAME) token.
function run()
{
    local user=$1
    local query=$2
    local out
    out=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}" --data-binary "$query")
    if [[ "$out" == *"DB::Exception"* ]]; then
        grep -oE '\([A-Z_]+\)' <<< "$out" | tail -1 | tr -d '()'
    else
        echo "$out"
    fi
}

function q()
{
    echo "SELECT groupArray(k) FROM (SELECT k FROM $1 ORDER BY k) SETTINGS $PINS${2:+, $2}"
}

echo "-- 01 distributed, no filter"
run "$u" "$(q d)"
echo "-- 02 distributed, filter keyed on the underlying table over a denied column"
run "$u" "$(q d "$F")"
echo "-- 03 distributed, filter keyed on the alias of the shard query"
run "$u" "$(q d "additional_table_filters = {'__table1': 'hidden = 1'}")"
echo "-- 04 distributed, filter keyed on itself over a denied column"
run "$u" "$(q d "additional_table_filters = {'$DB.d': 'hidden = 1'}")"
echo "-- 05 distributed, filter keyed on itself over a granted column"
run "$u" "$(q d "additional_table_filters = {'$DB.d': 'k = 2'}")"
echo "-- 06 distributed, the own filter is not overridden by the one keyed on the underlying table"
run "$u" "$(q d "additional_table_filters = {'$DB.d': 'k = 2', '$DB.t': 'k = 3'}")"
echo "-- 07 distributed over distributed"
run "$u" "$(q d2 "$F")"
run "$u" "$(q d2 "additional_table_filters = {'$DB.d2': 'k = 2'}")"
echo "-- 08 remote() reading the distributed table as the reader"
run "$u" "$(q "remote('127.0.0.2', $DB.d, '$u', '')" "$F")"
echo "-- 09 Remote table engine"
run "$u" "$(q r "$F")"
echo "-- 10 table created AS remote()"
run "$u" "$(q xr "$F")"
echo "-- 11 Remote database"
run "$u" "$(q "$REMOTE_DB.t" "$F")"
echo "-- 12 filter in the SETTINGS of a subquery"
run "$u" "SELECT groupArray(k) FROM (SELECT k FROM d ORDER BY k SETTINGS $F) SETTINGS $PINS"
echo "-- 13 distributed with the interserver secret: the shard runs as the reader and checks the filter"
run "$u" "$(q ds)"
run "$u" "$(q ds "$F")"
echo "-- 14 remote() in the query"
run default "$(q "remote('127.0.0.2', $DB.t)" "$F")"
echo "-- 15 cluster() in the query"
run default "$(q "cluster('test_shard_localhost', $DB.t)" "$F")"
echo "-- 16 distributed with the interserver secret, full grants"
run default "$(q ds "$F")"
echo "-- 17 distributed without the secret, full grants: only the own filter reaches the shards"
run default "$(q d "$F")"
echo "-- 18 remote() with credentials written in the query"
run "$u" "$(q "remote('127.0.0.2', $DB.t, 'default', '')" "$F")"
run "$u" "$(q "remote('127.0.0.2', $DB.t, 'default', '') AS r" "additional_table_filters = {'r': 'k = 2'}")"
echo "-- 19 a self-join keeps the filter keyed on the table for its other occurrence, also in a subquery and on a local shard"
for t in d r; do
    run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM $t AS l CROSS JOIN $t AS r SETTINGS $PINS, additional_table_filters = {'$DB.$t': 'k = 2'}"
    run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM $t AS l CROSS JOIN (SELECT k FROM $t) AS r SETTINGS $PINS, additional_table_filters = {'$DB.$t': 'k = 2'}"
done
run default "SELECT arraySort(groupArray((l.k, r.k))) FROM d AS l CROSS JOIN d AS r SETTINGS prefer_localhost_replica = 1, additional_table_filters = {'$DB.d': 'k = 2'}"
echo "-- 20 a self-join keeps the filter keyed on the short name in the current database (not the one of the shards)"
for t in d r; do
    run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM $t AS l CROSS JOIN $t AS r SETTINGS $PINS, additional_table_filters = {'$t': 'k = 2'}"
done
echo "-- 21 a self-join of an Alias over a distributed table keeps the filter keyed on the Alias"
run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM a AS l CROSS JOIN a AS r SETTINGS $PINS, additional_table_filters = {'$DB.a': 'k = 2'}"
run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM a AS l CROSS JOIN a AS r SETTINGS $PINS, additional_table_filters = {'a': 'k = 2'}"
echo "-- 22 only the selected (checked) entry reaches the shards, not a shadowed one over a denied column"
run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM d AS l CROSS JOIN d AS r SETTINGS $PINS, additional_table_filters = {'d': 'k = 2', '$DB.d': 'hidden = 0'}"
run "$u" "SELECT arraySort(groupArray((l.k, r.k))) FROM d AS l CROSS JOIN d AS r SETTINGS $PINS, additional_table_filters = {'l': 'k = 2', '$DB.d': 'hidden = 0'}"

$CLICKHOUSE_CLIENT -n -q "
DROP DATABASE IF EXISTS $REMOTE_DB;
DROP TABLE a, xr, r, ds, d2, d, t;
DROP USER IF EXISTS $u;
"
