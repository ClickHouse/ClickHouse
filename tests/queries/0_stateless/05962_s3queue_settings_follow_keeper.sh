#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper
# no-fasttest: the `S3Queue` engine is not built in the fast test.
# zookeeper: the settings of the queue are stored in keeper.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A fuzzed copy of a queue `CREATE` would share its `keeper_path`.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0"

# `ALTER TABLE ... MODIFY SETTING` on another server changes the `metadata` node of the queue in keeper; this test
# changes the node directly. A table of this server takes the new settings, and a new table is compared with them.
# These tables are in a `Memory` database, so that a restart never loads a definition that differs from keeper.
db="${CLICKHOUSE_DATABASE_1}"
keeper_path="/clickhouse/${CLICKHOUSE_DATABASE}/q"
engine="ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_q/', NOSIGN, 'CSV') SETTINGS mode = 'unordered', keeper_path = '${keeper_path}'"

function change_in_keeper()
{
    echo "INSERT INTO system.zookeeper (name, path, value) SELECT name, path, replaceOne(value, '$1', '$2') FROM system.zookeeper WHERE path = '${keeper_path}' AND name = 'metadata';"
}

function wait_for_loading_retries()
{
    for _ in {1..300}; do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = '${db}' AND table = 'q' AND name = 'loading_retries'")" = "$1" ] && return
        sleep 0.1
    done
}

function print_settings()
{
    $CLICKHOUSE_CLIENT -q "SELECT name, value FROM system.s3_queue_settings WHERE database = '${db}' AND table = 'q' AND name IN ('after_processing', 'loading_retries', 'tracked_files_limit', 'tracked_file_ttl_sec') ORDER BY name"
}

$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db} ENGINE = Memory; CREATE TABLE ${db}.q (x UInt64) ${engine}"

# A new table is compared with the settings in keeper, not with the older copy of this server.
$CLICKHOUSE_CLIENT -q "$(change_in_keeper '"after_processing":"keep"' '"after_processing":"delete"') CREATE TABLE ${db}.q_new (x UInt64) ${engine}, after_processing = 'delete'"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.q_old (x UInt64) ${engine}" 2>&1 | grep -o -m1 'METADATA_MISMATCH'
$CLICKHOUSE_CLIENT -q "SELECT table, value FROM system.s3_queue_settings WHERE database = '${db}' AND name = 'after_processing' ORDER BY table"

# A table takes the new settings without any query on this server.
$CLICKHOUSE_CLIENT -q "$(change_in_keeper '"tracked_files_limit":1000' '"tracked_files_limit":7') $(change_in_keeper '"tracked_files_ttl_sec":0' '"tracked_files_ttl_sec":60') $(change_in_keeper '"loading_retries":10' '"loading_retries":5')"
wait_for_loading_retries 5
print_settings

# `move` and `tag` also need the destination or the tag of a table, which keeper does not have, so the queue takes
# `keep`: it neither keeps deleting nor fails to commit.
$CLICKHOUSE_CLIENT -q "$(change_in_keeper '"after_processing":"delete"' '"after_processing":"tag"') $(change_in_keeper '"loading_retries":5' '"loading_retries":3')"
wait_for_loading_retries 3
print_settings

# A new table with the `tag` of keeper would run as `keep` here, so it is refused.
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.q_tag (x UInt64) ${engine}, after_processing = 'tag', after_processing_tag_key = 'k', after_processing_tag_value = 'v', tracked_files_limit = 7, tracked_file_ttl_sec = 60" 2>&1 | grep -o -m1 'METADATA_MISMATCH'

# A plain `ON CLUSTER` `ALTER` changes the settings this server runs with.
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.c (x UInt64) ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_c/', NOSIGN, 'CSV') SETTINGS mode = 'unordered', keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/c'"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "ALTER TABLE ${db}.c ON CLUSTER test_shard_localhost MODIFY SETTING after_processing = 'delete'"
$CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = '${db}' AND table = 'c' AND name = 'after_processing'"

# The table processes an object with the `after_processing` it took from keeper.
d_path="/clickhouse/${CLICKHOUSE_DATABASE}/d"
d_url="http://localhost:11111/test/${CLICKHOUSE_DATABASE}_d"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.d (x UInt64) ENGINE = S3Queue('${d_url}/*.csv', NOSIGN, 'CSV') SETTINGS mode = 'unordered', keeper_path = '${d_path}'"
$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (name, path, value) SELECT name, path, replaceOne(value, '\"after_processing\":\"keep\"', '\"after_processing\":\"delete\"') FROM system.zookeeper WHERE path = '${d_path}' AND name = 'metadata'"
for _ in {1..300}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = '${db}' AND table = 'd' AND name = 'after_processing'")" = delete ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, url = '${d_url}/f.csv', format = CSV) SELECT 1 SETTINGS s3_truncate_on_insert = 1"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.d_dst (x UInt64) ENGINE = MergeTree ORDER BY x; CREATE MATERIALIZED VIEW ${db}.d_mv TO ${db}.d_dst AS SELECT x FROM ${db}.d"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH OBJECT STORAGE QUEUE ${db}.d PATH '${CLICKHOUSE_DATABASE}_d/f.csv'"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM ${db}.d_dst), (SELECT count() FROM s3(s3_conn, url = '${d_url}/*.csv', format = CSV, structure = 'x UInt64') SETTINGS s3_throw_on_zero_files_match = 0)"

# With `parallel_inserts`, `processing_threads_num` is the number of streaming tasks, which only an `ALTER` on this
# server re-creates, so the value of the table stays the number of its tasks.
p_path="/clickhouse/${CLICKHOUSE_DATABASE}/p"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.p (x UInt64) ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_p/', NOSIGN, 'CSV') SETTINGS mode = 'unordered', keeper_path = '${p_path}', parallel_inserts = 1, processing_threads_num = 2"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${db}.p_dst (x UInt64) ENGINE = Null; CREATE MATERIALIZED VIEW ${db}.p_mv TO ${db}.p_dst AS SELECT x FROM ${db}.p"
function print_p_threads()
{
    $CLICKHOUSE_CLIENT -q "SELECT (SELECT value FROM system.s3_queue_settings WHERE database = '${db}' AND table = 'p' AND name = 'processing_threads_num'), (SELECT count() FROM system.background_schedule_pool WHERE database = '${db}' AND table = 'p' AND log_name = 'ObjectStorageQueueStreamingTask')"
}
$CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (name, path, value) SELECT name, path, replaceOne(replaceOne(value, '\"processing_threads_num\":2', '\"processing_threads_num\":4'), '\"loading_retries\":10', '\"loading_retries\":5') FROM system.zookeeper WHERE path = '${p_path}' AND name = 'metadata'"
for _ in {1..300}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = '${db}' AND table = 'p' AND name = 'loading_retries'")" = 5 ] && break
    sleep 0.1
done
print_p_threads
$CLICKHOUSE_CLIENT -q "ALTER TABLE ${db}.p MODIFY SETTING processing_threads_num = 3"
print_p_threads

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}"

# A queue keeps one watch on its `metadata` node however often its table is detached and attached, and the watch
# reaches the table attached last. Only `loading_retries` is changed in keeper, which is not compared when a table
# attaches, so this table can be in the database of the test.
w_path="/clickhouse/${CLICKHOUSE_DATABASE}/w"
$CLICKHOUSE_CLIENT -q "CREATE TABLE w (x UInt64) ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_w/', NOSIGN, 'CSV') SETTINGS mode = 'unordered', keeper_path = '${w_path}'"
for _ in {1..5}; do
    $CLICKHOUSE_CLIENT -q "DETACH TABLE w; ATTACH TABLE w"
done
for _ in {1..300}; do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_watches WHERE path = '${w_path}/metadata'")" -ge 1 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_watches WHERE path = '${w_path}/metadata'"
function change_w_loading_retries()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (name, path, value) SELECT name, path, replaceOne(value, '\"loading_retries\":$1', '\"loading_retries\":$2') FROM system.zookeeper WHERE path = '${w_path}' AND name = 'metadata'"
    for _ in {1..300}; do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 'w' AND name = 'loading_retries'")" = "$2" ] && return
        sleep 0.1
    done
}
# The second change can only arrive through the watch, after the task of the last `ATTACH` has read the node.
change_w_loading_retries 10 5
change_w_loading_retries 5 3
$CLICKHOUSE_CLIENT -q "SELECT value FROM system.s3_queue_settings WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 'w' AND name = 'loading_retries'"
$CLICKHOUSE_CLIENT -q "DROP TABLE w"
