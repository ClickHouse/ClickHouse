#!/usr/bin/env bash
# Tags: use-rocksdb
# The direct join through an `Alias` checks the access and locks the target as a read of the alias does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
lazy="${CLICKHOUSE_DATABASE}_lazy"
overlay="${CLICKHOUSE_DATABASE}_overlay"
keys="(SELECT arrayJoin([1, 2, 3])::UInt64 AS k) AS l"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${overlay}; DROP DATABASE IF EXISTS ${lazy}; DROP USER IF EXISTS ${user}"
}
trap cleanup EXIT

function run_as_user()
{
    local result
    result=$($CLICKHOUSE_CLIENT --user "$user" -q "$1" 2>&1)
    grep -o -m1 "ACCESS_DENIED" <<< "$result" || echo "$result"
}

function is_direct()
{
    $CLICKHOUSE_CLIENT "${@:2}" -q "EXPLAIN actions = 1 SELECT l.k, t.v FROM ${keys} LEFT JOIN $1 AS t ON l.k = t.k" | grep -c "DirectKeyValueJoin"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO src VALUES (1, 'd1'), (2, 'd2');
    CREATE DICTIONARY dict (k UInt64, v String) PRIMARY KEY k
        SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'src')) LAYOUT(HASHED()) LIFETIME(0);
    CREATE TABLE dict_alias ENGINE = Alias('dict');

    CREATE TABLE rdb (k UInt64, v String, secret String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
    INSERT INTO rdb VALUES (1, 'r1', 's1'), (2, 'r2', 's2');
    CREATE TABLE rdb_alias ENGINE = Alias('rdb');

    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT ON rdb_alias TO ${user};
    GRANT SELECT ON dict_alias TO ${user};
"

echo "--- grant on the alias only"
run_as_user "SELECT l.k, t.v FROM ${keys} LEFT JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL"
run_as_user "SELECT l.k, t.v FROM ${keys} LEFT JOIN dict_alias AS t ON l.k = t.k ORDER BY ALL"

echo "--- grant on some columns of the target"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(k, v) ON rdb TO ${user}; GRANT SELECT(k, v) ON dict TO ${user}"
run_as_user "SELECT l.k, t.v FROM ${keys} LEFT JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL"
run_as_user "SELECT l.k, t.secret FROM ${keys} LEFT JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL"
run_as_user "SELECT l.k, t.v FROM ${keys} LEFT JOIN dict_alias AS t ON l.k = t.k ORDER BY ALL"
$CLICKHOUSE_CLIENT -q "GRANT dictGet ON dict TO ${user}"
run_as_user "SELECT l.k, t.v FROM ${keys} LEFT JOIN dict_alias AS t ON l.k = t.k ORDER BY ALL"

for table in rdb_alias rdb
do
    echo "--- row policy on ${table}: no direct join"
    is_direct rdb_alias --user "$user"
    $CLICKHOUSE_CLIENT -q "CREATE ROW POLICY p ON ${table} FOR SELECT USING k = 1 TO ${user}"
    is_direct rdb_alias --user "$user"
    run_as_user "SELECT l.k, t.v FROM ${keys} LEFT JOIN rdb_alias AS t ON l.k = t.k ORDER BY ALL"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY p ON ${table}"
done

echo "--- a table that is loaded lazily, and a table of an Overlay database"
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${lazy} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE ${lazy}.t (k UInt64, v String) ENGINE = EmbeddedRocksDB PRIMARY KEY k;
    INSERT INTO ${lazy}.t VALUES (1, 'z1'), (2, 'z2');
    CREATE DATABASE ${overlay} ENGINE = Overlay(${lazy});
    CREATE TABLE lazy_alias ENGINE = Alias('${lazy}', 't');
    DETACH DATABASE ${lazy};
    ATTACH DATABASE ${lazy};
    SELECT engine FROM system.tables WHERE database = '${lazy}';
"
is_direct lazy_alias
is_direct "${overlay}.t"
$CLICKHOUSE_CLIENT -q "SELECT l.k, t.v FROM ${keys} LEFT JOIN lazy_alias AS t ON l.k = t.k ORDER BY ALL SETTINGS join_algorithm = 'direct'"
$CLICKHOUSE_CLIENT -q "SELECT l.k, t.v FROM ${keys} LEFT JOIN ${overlay}.t AS t ON l.k = t.k ORDER BY ALL SETTINGS join_algorithm = 'direct'"

echo "--- the target is locked while the keys are looked up"
query_id="${CLICKHOUSE_DATABASE}_join"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "
    SELECT sum(length(t.v) + sleepEachRow(0.2)) FROM numbers(600) AS l LEFT JOIN rdb_alias AS t ON l.number = t.k
    SETTINGS join_algorithm = 'direct', max_block_size = 1, max_threads = 1" > /dev/null 2>&1 &

started=0
for _ in {1..300}
do
    started=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '${query_id}' AND read_rows > 0")
    [ "$started" = "1" ] && break
    sleep 0.1
done
echo "started: ${started}"
$CLICKHOUSE_CLIENT --lock_acquire_timeout 1 -q "TRUNCATE TABLE rdb" 2>&1 | grep -o -m1 "DEADLOCK_AVOIDED"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '${query_id}' SYNC FORMAT Null"
wait
$CLICKHOUSE_CLIENT -q "SELECT count() FROM rdb"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE lazy_alias;
    DROP TABLE dict_alias;
    DROP TABLE rdb_alias;
    DROP DICTIONARY dict;
    DROP TABLE rdb;
    DROP TABLE src;
"
