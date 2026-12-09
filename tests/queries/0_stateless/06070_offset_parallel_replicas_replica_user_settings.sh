#!/usr/bin/env bash
# Tags: shard

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Users are server-global, so their names carry the test database: the flaky check runs copies of this test concurrently.
db="${CLICKHOUSE_DATABASE}"
ro="ro_${db}"
ro_sk="ro_sk_${db}"
ro_ck="ro_ck_${db}"
ro_ckr="ro_ckr_${db}"
ro_ckb="ro_ckb_${db}"
max1="max1_${db}"
max1c="max1c_${db}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro, $ro_sk, $ro_ck, $ro_ckr, $ro_ckb, $max1, $max1c;
    CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY intHash32(id) SAMPLE BY intHash32(id);
    INSERT INTO t SELECT number FROM numbers(100);
    CREATE VIEW v DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT id FROM t;
    CREATE USER $ro IDENTIFIED WITH no_password SETTINGS readonly = 1;
    CREATE USER $ro_sk IDENTIFIED WITH no_password
        SETTINGS readonly = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key';
    CREATE USER $ro_ck IDENTIFIED WITH no_password
        SETTINGS readonly = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'custom_key_sampling',
        parallel_replicas_custom_key = 'id';
    CREATE USER $ro_ckr IDENTIFIED WITH no_password
        SETTINGS readonly = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'custom_key_range',
        parallel_replicas_custom_key = 'id';
    CREATE USER $ro_ckb IDENTIFIED WITH no_password
        SETTINGS readonly = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'custom_key_range',
        parallel_replicas_custom_key = 'id', parallel_replicas_custom_key_range_lower = 10, parallel_replicas_custom_key_range_upper = 1000;
    CREATE USER $max1 IDENTIFIED WITH no_password SETTINGS max_parallel_replicas = 1;
    CREATE USER $max1c IDENTIFIED WITH no_password SETTINGS max_parallel_replicas = 1 CONST;
    GRANT SELECT ON $db.* TO $ro, $ro_sk, $ro_ck, $ro_ckr, $ro_ckb, $max1, $max1c;
    CREATE VIEW v_ro DEFINER = $ro SQL SECURITY DEFINER AS SELECT id FROM t;
    CREATE VIEW v_ro_sk DEFINER = $ro_sk SQL SECURITY DEFINER AS SELECT id FROM t;"

# Each replica of `remote` reads the part of the data that `parallel_replicas_count` / `parallel_replica_offset` give it.
# With `prefer_localhost_replica = 0` every replica receives a secondary query of the user named in `remote`.
# A shipped query plan is another path, so `serialize_query_plan` is pinned.
sampling="enable_parallel_replicas = 1, parallel_replicas_mode = 'sampling_key', prefer_localhost_replica = 0, serialize_query_plan = 0"
custom_key="enable_parallel_replicas = 1, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id', max_parallel_replicas = 2, prefer_localhost_replica = 0, serialize_query_plan = 0"
custom_key_range="enable_parallel_replicas = 1, parallel_replicas_mode = 'custom_key_range', parallel_replicas_custom_key = 'id', max_parallel_replicas = 2, prefer_localhost_replica = 0, serialize_query_plan = 0"
# The error names the user (with the random database) before this part, so only this part is printed.
lost="the parallel replicas settings .* that the initiator passed"

# A query that must fail: prints the lost settings and the error code.
expect_lost()
{
    local out
    out=$($CLICKHOUSE_CLIENT -q "$1" 2>&1)
    grep -o -m1 "$lost" <<< "$out"
    grep -o -m1 "SETTING_CONSTRAINT_VIOLATION" <<< "$out"
}

echo "-- sampling key, a readonly remote user that has the parallel replicas settings: each row once"
for hedged in 0 1; do
    $CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$ro_sk', '') SETTINGS $sampling, max_parallel_replicas = 2, use_hedged_requests = $hedged"
done

echo "-- sampling key, a readonly remote user without them: the query fails and names the lost settings"
expect_lost "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$ro', '') SETTINGS $sampling, max_parallel_replicas = 2"

echo "-- custom key, two shards, a readonly remote user that has the parallel replicas settings: each row once per shard"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro_ck', '') SETTINGS $custom_key"

echo "-- custom key, two shards, a readonly remote user without them: the query fails and names the lost settings"
expect_lost "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro', '') SETTINGS $custom_key"

echo "-- custom key range, two shards, a readonly remote user that has the parallel replicas settings: each row once per shard"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro_ckr', '') SETTINGS $custom_key_range"

echo "-- custom key range, a readonly remote user that has the mode but not the passed range bound: the query fails and names it"
expect_lost "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro_ckr', '') SETTINGS $custom_key_range, parallel_replicas_custom_key_range_upper = 100"

echo "-- custom key range, a readonly remote user whose profile has other range bounds: the query fails and names both"
expect_lost "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro_ckb', '') SETTINGS $custom_key_range"

echo "-- one replica gets no part: a readonly remote user reads all the data"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS $sampling, max_parallel_replicas = 2"

echo "-- the initiator's default max_parallel_replicas is passed: a remote user with max_parallel_replicas = 1 reads its part"
for hedged in 0 1; do
    $CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$max1', '') SETTINGS $sampling, use_hedged_requests = $hedged"
done

echo "-- sampling key, a remote user whose constraint pins max_parallel_replicas = 1: the query fails and names it"
expect_lost "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$max1c', '') SETTINGS $sampling, max_parallel_replicas = 2"

echo "-- sampling key, a SQL SECURITY DEFINER view on the replicas, compatibility passed: each row once"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.v) SETTINGS $sampling, max_parallel_replicas = 2, compatibility = ''"

echo "-- sampling key, a view whose readonly definer has the parallel replicas settings, read as that user: each row once"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.v_ro_sk, '$ro_sk', '') SETTINGS $sampling, max_parallel_replicas = 2"

echo "-- sampling key, a view whose readonly definer does not have them: the query fails and names the lost settings"
expect_lost "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.v_ro) SETTINGS $sampling, max_parallel_replicas = 2"

$CLICKHOUSE_CLIENT -q "DROP VIEW v_ro SYNC; DROP VIEW v_ro_sk SYNC; DROP USER $ro, $ro_sk, $ro_ck, $ro_ckr, $ro_ckb, $max1, $max1c"
