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
max1="max1_${db}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $ro, $ro_sk, $ro_ck, $max1;
    CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY intHash32(id) SAMPLE BY intHash32(id);
    INSERT INTO t SELECT number FROM numbers(100);
    CREATE USER $ro IDENTIFIED WITH no_password SETTINGS readonly = 1;
    CREATE USER $ro_sk IDENTIFIED WITH no_password
        SETTINGS readonly = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'sampling_key';
    CREATE USER $ro_ck IDENTIFIED WITH no_password
        SETTINGS readonly = 1, enable_parallel_replicas = 1, max_parallel_replicas = 2, parallel_replicas_mode = 'custom_key_sampling',
        parallel_replicas_custom_key = 'id';
    CREATE USER $max1 IDENTIFIED WITH no_password SETTINGS max_parallel_replicas = 1;
    GRANT SELECT ON $db.* TO $ro, $ro_sk, $ro_ck, $max1;"

# Each replica of `remote` reads the part of the data that `parallel_replicas_count` / `parallel_replica_offset` give it.
# With `prefer_localhost_replica = 0` every replica receives a secondary query of the user named in `remote`.
# A shipped query plan is another path, so `serialize_query_plan` is pinned.
sampling="enable_parallel_replicas = 1, parallel_replicas_mode = 'sampling_key', prefer_localhost_replica = 0, serialize_query_plan = 0"
custom_key="enable_parallel_replicas = 1, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'id', max_parallel_replicas = 2, prefer_localhost_replica = 0, serialize_query_plan = 0"

echo "-- sampling key, a readonly remote user that has the parallel replicas settings: each row once"
for hedged in 0 1; do
    $CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$ro_sk', '') SETTINGS $sampling, max_parallel_replicas = 2, use_hedged_requests = $hedged"
done

echo "-- sampling key, a readonly remote user without them: the query fails"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$ro', '') SETTINGS $sampling, max_parallel_replicas = 2" 2>&1 | grep -o -m1 "SETTING_CONSTRAINT_VIOLATION"

echo "-- custom key, two shards, a readonly remote user that has the parallel replicas settings: each row once per shard"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro_ck', '') SETTINGS $custom_key"

echo "-- custom key, two shards, a readonly remote user without them: the query fails"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2},127.0.0.{3|4}', $db.t, '$ro', '') SETTINGS $custom_key" 2>&1 | grep -o -m1 "SETTING_CONSTRAINT_VIOLATION"

echo "-- one replica gets no part: a readonly remote user reads all the data"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.2', $db.t, '$ro', '') SETTINGS $sampling, max_parallel_replicas = 2"

echo "-- the initiator's default max_parallel_replicas is passed: a remote user with max_parallel_replicas = 1 reads its part"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(id) FROM remote('127.0.0.{1|2}', $db.t, '$max1', '') SETTINGS $sampling"

$CLICKHOUSE_CLIENT -q "DROP USER $ro, $ro_sk, $ro_ck, $max1"
