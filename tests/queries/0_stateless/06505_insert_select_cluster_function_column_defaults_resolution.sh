#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs MinIO

# The `DEFAULT` expressions of the destination table that an `INSERT ... SELECT FROM <cluster function>` inserting on
# the initiator sends to the nodes, and how the nodes resolve them. All nodes of the cluster below are this server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eu

S3_DIR="http://localhost:11111/test/${CLICKHOUSE_DATABASE}/06505"
CLUSTER="test_cluster_one_shard_three_replicas_localhost"

function write_file()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('${S3_DIR}/$1', 'JSONEachRow', '$2') SETTINGS s3_truncate_on_insert = 1 VALUES $3"
}

write_file part_1.jsonl "id UInt32" "(1), (3)"

# A `DEFAULT` with a secret argument, or reading a column the nodes do not have, is not sent, but a `DEFAULT` reading such a
# column is, and reads the value stored for it: the one in the file, or the default value of its type.
write_file mat.jsonl "id UInt32, x UInt32, h String" "(2, 5, 'hh')"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS mat_06505;
    CREATE TABLE mat_06505 (id UInt32, m UInt32 MATERIALIZED id + 100, x UInt32 DEFAULT m + 1, b UInt32 DEFAULT x + 1, q UInt32 DEFAULT 7,
        h String DEFAULT HMAC('sha256', toString(id), 'k'), l UInt64 DEFAULT length(h))
    ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO mat_06505 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/{part_1,mat}.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0"
echo "--- DEFAULT reading a column whose DEFAULT is not sent ---"
$CLICKHOUSE_CLIENT -q "SELECT id, x, b, q, h, l FROM mat_06505 ORDER BY id"

# A name the analyzer resolves as a function is not a column the nodes lack.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS fn_06505;
    CREATE TABLE fn_06505 (id UInt32, ts DateTime DEFAULT CURRENT_TIMESTAMP, ids Array(UInt32) DEFAULT [id, id + 1],
        s Array(String) DEFAULT arrayMap(toString, ids)) ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO fn_06505 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/part_1.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0"
echo "--- DEFAULT calling functions written without arguments ---"
$CLICKHOUSE_CLIENT -q "SELECT id, ts > '2020-01-01', s FROM fn_06505 ORDER BY id"

# The `DEFAULT` of a structure written by the user is resolved against that structure, not against the table.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS fn_user_06505;
    CREATE TABLE fn_user_06505 (id UInt32, ts DateTime, now UInt8) ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO fn_user_06505 (id, ts) SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/part_1.jsonl', format = 'JSONEachRow',
        structure = 'id UInt32, ts DateTime DEFAULT now')
    SETTINGS parallel_distributed_insert_select = 0"
echo "--- explicit structure with a DEFAULT calling a function named like a column of the table ---"
$CLICKHOUSE_CLIENT -q "SELECT id, ts > '2020-01-01' FROM fn_user_06505 ORDER BY id"

write_file sub.jsonl "id UInt32, payload Tuple(v UInt32)" "(1, tuple(5))"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS sub_06505;
    CREATE TABLE sub_06505 (id UInt32, payload Tuple(v UInt32), d UInt32 DEFAULT payload.v) ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO sub_06505 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/sub.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0"
echo "--- DEFAULT reading a subcolumn ---"
$CLICKHOUSE_CLIENT -q "SELECT id, d FROM sub_06505"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS dict_dst_06505;
    DROP DICTIONARY IF EXISTS dict_06505;
    DROP TABLE IF EXISTS dict_src_06505;
    DROP TABLE IF EXISTS join_06505;
    DROP TABLE IF EXISTS set_06505;
    CREATE TABLE dict_src_06505 (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO dict_src_06505 VALUES (1, 100), (3, 300);
    CREATE DICTIONARY dict_06505 (id UInt32, v UInt32) PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'dict_src_06505' DB '${CLICKHOUSE_DATABASE}')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE join_06505 (id UInt32, w UInt32) ENGINE = Join(ANY, LEFT, id);
    INSERT INTO join_06505 VALUES (1, 10), (3, 30);
    CREATE TABLE set_06505 (id UInt32) ENGINE = Set;
    INSERT INTO set_06505 VALUES (1), (3);
    CREATE TABLE dict_dst_06505 (id UInt32, v UInt32 DEFAULT dictGet(${CLICKHOUSE_DATABASE}.dict_06505, 'v', id),
        w UInt32 DEFAULT joinGet(${CLICKHOUSE_DATABASE}.join_06505, 'w', id),
        s UInt8 DEFAULT id IN ${CLICKHOUSE_DATABASE}.set_06505) ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO dict_dst_06505 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/part_1.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0"
echo "--- DEFAULT reading a dictionary, a Join table and a Set table by identifier ---"
$CLICKHOUSE_CLIENT -q "SELECT id, v, w, s FROM dict_dst_06505 ORDER BY id"

# A `DEFAULT` written in the `structure` argument keeps a plain identifier on the right of `IN`.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS in_06505;
    CREATE TABLE in_06505 (id UInt32, s UInt8) ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO in_06505 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/part_1.jsonl', format = 'JSONEachRow',
        structure = 'id UInt32, s UInt8 DEFAULT id IN ${CLICKHOUSE_DATABASE}.set_06505')
    SETTINGS parallel_distributed_insert_select = 0"
echo "--- explicit structure with a DEFAULT reading a Set table by identifier ---"
$CLICKHOUSE_CLIENT -q "SELECT id, s FROM in_06505 ORDER BY id"

# A `DEFAULT` with a secret argument is not sent, so the key never reaches the logs of the nodes.
write_file sec.jsonl "id UInt32, p String" "(1, 'a')"
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS sec_06505;
    CREATE TABLE sec_06505 (id UInt32, p String, h String DEFAULT HMAC('sha256', p, 'k3y_06505')) ENGINE = MergeTree ORDER BY id;
"
$CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_06505_secret" -q "
    INSERT INTO sec_06505 SELECT * FROM s3Cluster('${CLUSTER}', '${S3_DIR}/sec.jsonl', 'JSONEachRow')
    SETTINGS parallel_distributed_insert_select = 0"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
echo "--- DEFAULT with a secret argument ---"
$CLICKHOUSE_CLIENT -q "SELECT countIf(query LIKE '%k3y_06505%'), count() > 0 FROM system.query_log
    WHERE event_date >= yesterday() AND initial_query_id = '${CLICKHOUSE_DATABASE}_06505_secret' AND NOT is_initial_query
    AND current_database IN ['default', currentDatabase()]"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mat_06505;
    DROP TABLE fn_06505;
    DROP TABLE fn_user_06505;
    DROP TABLE sub_06505;
    DROP TABLE dict_dst_06505;
    DROP TABLE in_06505;
    DROP TABLE set_06505;
    DROP DICTIONARY dict_06505;
    DROP TABLE dict_src_06505;
    DROP TABLE join_06505;
    DROP TABLE sec_06505;
"
