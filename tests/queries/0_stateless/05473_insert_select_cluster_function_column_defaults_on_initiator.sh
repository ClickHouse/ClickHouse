#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs MinIO

# An `INSERT ... SELECT FROM <cluster function>` that inserts on the initiator must fill the fields missing in the
# files with the `DEFAULT` expressions of the destination table, the same as a plain `INSERT ... SELECT FROM s3(...)`.
# All nodes of the clusters below are this server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eu

S3_DIR="http://localhost:11111/test/${CLICKHOUSE_DATABASE}/05473"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"
S3_GLOB="${S3_DIR}/part_{1,2}.jsonl"
PARALLEL_REPLICAS="enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0, max_parallel_replicas = 3,
    cluster_for_parallel_replicas = '${CLUSTER}', parallel_replicas_for_cluster_engines = 1"

function write_file()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('${S3_DIR}/$1', 'JSONEachRow', '$2') SETTINGS s3_truncate_on_insert = 1 VALUES $3"
}

# The first file has none of the defaulted fields, the second one has all of them.
write_file part_1.jsonl "id UInt32" "(1), (3)"
write_file part_2.jsonl "id UInt32, d Date, q UInt32, e UInt32" "(2, '2001-02-03', 5, 6)"

COLUMNS="id UInt32, d Date DEFAULT '2000-01-01', q UInt32 DEFAULT 7, e UInt32 DEFAULT id * 10"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS local_05473;
    DROP TABLE IF EXISTS dist_key_05473;
    DROP TABLE IF EXISTS dist_rand_05473;
    CREATE TABLE local_05473 (${COLUMNS}) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE dist_key_05473 AS local_05473 ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), local_05473, id);
    CREATE TABLE dist_rand_05473 AS local_05473 ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), local_05473, rand());
"

function check()
{
    echo "--- $1 ---"
    $CLICKHOUSE_CLIENT -q "SELECT * FROM local_05473 ORDER BY id"
    $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE local_05473"
}

# A deterministic sharding key makes the parallel distributed `INSERT SELECT` fall back to the ordinary one.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO dist_key_05473 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_GLOB}', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1"
check "Distributed with a deterministic sharding key"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO dist_rand_05473 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_GLOB}', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0, distributed_foreground_insert = 1"
check "parallel_distributed_insert_select = 0"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO local_05473 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_GLOB}', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2"
check "non-replicated destination"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO dist_key_05473 SELECT * FROM s3('${S3_GLOB}', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1, ${PARALLEL_REPLICAS}"
check "s3 with parallel replicas into Distributed with a deterministic sharding key"

# The `DEFAULT` of a structure written by the user is kept too.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO local_05473 (id, q) SELECT * FROM s3Cluster('${CLUSTER}', '${S3_GLOB}', format = 'JSONEachRow', structure = 'id UInt32, q UInt32 DEFAULT 42')
    SETTINGS parallel_distributed_insert_select = 0"
check "explicit structure with a DEFAULT as key-value argument"

# With the default values of the types the rows got `1970-01-01` and the TTL deleted them.
write_file events.jsonl "id UInt32, event_time DateTime" "(1, now()), (2, now())"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS events_local_05473;
    DROP TABLE IF EXISTS events_dist_05473;
    CREATE TABLE events_local_05473 (id UInt32, event_time DateTime, event_date Date DEFAULT toDate(event_time))
    ENGINE = MergeTree ORDER BY id TTL event_date + INTERVAL 30 DAY;
    CREATE TABLE events_dist_05473 AS events_local_05473 ENGINE = Distributed('test_cluster_two_shards_localhost', currentDatabase(), events_local_05473, id);
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO events_dist_05473 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/events.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 2, distributed_foreground_insert = 1"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE events_local_05473 FINAL"
echo "--- DEFAULT reading a column of the files, with TTL ---"
$CLICKHOUSE_CLIENT -q "SELECT count(), min(event_date) > '2020-01-01' FROM events_local_05473"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE dist_key_05473;
    DROP TABLE dist_rand_05473;
    DROP TABLE local_05473;
    DROP TABLE events_dist_05473;
    DROP TABLE events_local_05473;
"
