#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, zookeeper
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: the data can be inserted on a different node

# An ordered queue with hive partitioning keeps the last processed file of every partition in a Keeper node.
# `date=2025-01-01_/city=x` and `date=2025-01-01/_city=x` must not share it, also when it was written by an older version.
# Older versions read only the shared old node `date=2025-01-01___city=x`, so it must still hold the greatest processed file.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function upload()
{
    local path=$1 id=$2
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/test/${path}', format = CSV)
        SELECT ${id} SETTINGS s3_truncate_on_insert = 1
    "
}

function create_queue()
{
    local queue=$1 glob=${2:-*/*/*.csv}
    $CLICKHOUSE_CLIENT --send_logs_level=error -q "
        CREATE TABLE dst_${queue} (id UInt32) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE ${queue} (id UInt32)
        ENGINE = S3Queue('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_05876_${queue}/${glob}', 'CSV')
        SETTINGS
            keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/05876_${queue}',
            mode = 'ordered',
            partitioning_mode = 'hive',
            processing_threads_num = 1,
            after_processing = 'keep',
            polling_min_timeout_ms = 300,
            polling_max_timeout_ms = 600;
    "
}

function create_mv()
{
    local queue=$1
    $CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW mv_${queue} TO dst_${queue} AS SELECT id FROM ${queue}"
}

function flush()
{
    local queue=$1 path=$2
    $CLICKHOUSE_CLIENT --max_execution_time 120 -q "SYSTEM FLUSH OBJECT STORAGE QUEUE ${queue} PATH '${CLICKHOUSE_DATABASE}_05876_${queue}/${path}'"
}

function nodes()
{
    local queue=$1
    $CLICKHOUSE_CLIENT -q "
        SELECT name, replaceOne(value, '${CLICKHOUSE_DATABASE}_05876_${queue}/', '') FROM system.zookeeper
        WHERE path = '/clickhouse/${CLICKHOUSE_DATABASE}/05876_${queue}/processed' ORDER BY name;
    "
}

function bucket()
{
    local queue=$1
    $CLICKHOUSE_CLIENT -q "
        SELECT 'bucket node', replaceOne(JSONExtractString(value, 'file_path'), '${CLICKHOUSE_DATABASE}_05876_${queue}/', '')
        FROM system.zookeeper WHERE path = '/clickhouse/${CLICKHOUSE_DATABASE}/05876_${queue}' AND name = 'processed';
    "
}

function show()
{
    local queue=$1
    $CLICKHOUSE_CLIENT -q "SELECT groupArray(id) FROM (SELECT id FROM dst_${queue} ORDER BY id)"
    nodes "${queue}"
    $CLICKHOUSE_CLIENT -q "DROP TABLE mv_${queue} SYNC; DROP TABLE ${queue} SYNC;"
}

echo "Two partitions with the same old node name"
P="${CLICKHOUSE_DATABASE}_05876_qa"
upload "${P}/date=2025-01-01_/city=x/b.csv" 2
create_queue qa
create_mv qa
flush qa "date=2025-01-01_/city=x/b.csv"
upload "${P}/date=2025-01-01/_city=x/a.csv" 1
upload "${P}/date=2025-01-02/_city=x/a.csv" 3
upload "${P}/date=2025-01-03/city=z/a.csv" 4
flush qa "date=2025-01-02/_city=x/a.csv"
flush qa "date=2025-01-03/city=z/a.csv"
flush qa "date=2025-01-01/_city=x/a.csv"
show qa

echo "Keeper nodes left by an older version"
P="${CLICKHOUSE_DATABASE}_05876_qb"
KB="/clickhouse/${CLICKHOUSE_DATABASE}/05876_qb"
create_queue qb
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KB}', 'processed',
        '{\"file_path\":\"${P}/date=2025-01-03/city=z/b.csv\",\"last_processed_timestamp\":0,\"last_exception\":\"\",\"retries\":0,\"processor_id\":\"\"}';
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KB}/processed', 'date=2025-01-01___city=x', '${P}/date=2025-01-01_/city=x/b.csv';
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KB}/processed', 'date=2025-01-03_city=z', '${P}/date=2025-01-03/city=z/b.csv';
"
upload "${P}/date=2025-01-01_/city=x/a.csv" 10
upload "${P}/date=2025-01-01_/city=x/c.csv" 11
upload "${P}/date=2025-01-01/_city=x/a.csv" 12
upload "${P}/date=2025-01-03/city=z/a.csv" 13
upload "${P}/date=2025-01-03/city=z/c.csv" 14
# Without a materialized view only a file that is already processed can be flushed.
flush qb "date=2025-01-01_/city=x/a.csv"
flush qb "date=2025-01-03/city=z/a.csv"
create_mv qb
flush qb "date=2025-01-01_/city=x/c.csv"
flush qb "date=2025-01-01/_city=x/a.csv"
flush qb "date=2025-01-03/city=z/c.csv"
show qb

# `date=2025-01-01/_/city=x` and `a/b/date=2025-01-01__city=x` share the old node `date=2025-01-01____city=x`,
# which is also the node of the second one: the first one advances it only until the second one uses it.
echo "An underscore-only directory"
P="${CLICKHOUSE_DATABASE}_05876_qc"
upload "${P}/date=2025-01-01/_/city=x/a.csv" 21
create_queue qc '*/*/*/*.csv'
create_mv qc
flush qc "date=2025-01-01/_/city=x/a.csv"
nodes qc
upload "${P}/a/b/date=2025-01-01__city=x/a.csv" 22
flush qc "a/b/date=2025-01-01__city=x/a.csv"
upload "${P}/date=2025-01-01/_/city=x/b.csv" 23
flush qc "date=2025-01-01/_/city=x/b.csv"
show qc

# A `"` in a directory name is literal: `p=a"1` and `p=b"2` are two partitions, older versions found no hive part in them
# and used the bucket node. `p="a"b`, `p="a"c` and `p="a"d` are three partitions too, older versions named them `p="a`,
# which is not the node of a kept part, so it is advanced.
echo "Double quotes"
P="${CLICKHOUSE_DATABASE}_05876_qd"
upload "${P}/p=b\"2/a.csv" 32
upload "${P}/p=\"a\"c/a.csv" 42
create_queue qd '*/*.csv'
create_mv qd
flush qd 'p=b"2/a.csv'
flush qd 'p="a"c/a.csv'
upload "${P}/p=a\"1/a.csv" 31
upload "${P}/p=\"a\"b/a.csv" 41
flush qd 'p=a"1/a.csv'
flush qd 'p="a"b/a.csv'
upload "${P}/p=\"a\"d/a.csv" 43
flush qd 'p="a"d/a.csv'
show qd

echo "Double quotes, Keeper nodes left by an older version"
P="${CLICKHOUSE_DATABASE}_05876_qe"
KE="/clickhouse/${CLICKHOUSE_DATABASE}/05876_qe"
create_queue qe '*/*.csv'
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KE}', 'processed',
        format('{{\"file_path\":{},\"last_processed_timestamp\":0,\"last_exception\":\"\",\"retries\":0,\"processor_id\":\"\"}}',
            toJSONString('${P}/p=a\"1/a.csv'));
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KE}/processed', 'p=\"a', '${P}/p=\"a\"b/a.csv';
"
upload "${P}/p=a\"1/a.csv" 50
upload "${P}/p=a\"1/b.csv" 51
upload "${P}/p=\"a\"b/a.csv" 52
upload "${P}/p=\"a\"b/b.csv" 53
flush qe 'p=a"1/a.csv'
flush qe 'p="a"b/a.csv'
create_mv qe
flush qe 'p=a"1/b.csv'
flush qe 'p="a"b/b.csv'
show qe

# Other partitions replace the bucket node and `p="a"`, the only records of `p=a"1` and `p="a"b`: after a reattach
# their files must still be processed.
echo "Double quotes, Keeper nodes left by an older version and replaced by other partitions"
P="${CLICKHOUSE_DATABASE}_05876_qf"
KF="/clickhouse/${CLICKHOUSE_DATABASE}/05876_qf"
create_queue qf '*/*.csv'
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KF}', 'processed',
        format('{{\"file_path\":{},\"last_processed_timestamp\":0,\"last_exception\":\"\",\"retries\":0,\"processor_id\":\"\"}}',
            toJSONString('${P}/p=a\"1/a.csv'));
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KF}/processed', 'p=\"a', '${P}/p=\"a\"b/a.csv';
"
upload "${P}/p=a\"1/a.csv" 60
upload "${P}/p=\"a\"b/a.csv" 61
upload "${P}/p=b\"2/a.csv" 62
upload "${P}/p=\"a\"c/a.csv" 63
flush qf 'p=a"1/a.csv'
flush qf 'p="a"b/a.csv'
create_mv qf
flush qf 'p="a"c/a.csv'
flush qf 'p=b"2/a.csv'
$CLICKHOUSE_CLIENT -q "DROP TABLE mv_qf SYNC; DETACH TABLE qf SYNC; ATTACH TABLE qf;"
create_mv qf
flush qf 'p=a"1/a.csv'
flush qf 'p="a"b/a.csv'
show qf

# Older versions kept `date=2025-01-01/_/city=x` in `date=2025-01-01____city=x`, the own node of `a/b/date=2025-01-01__city=x`.
echo "An underscore-only directory, Keeper nodes left by an older version and replaced by another partition"
P="${CLICKHOUSE_DATABASE}_05876_qg"
KG="/clickhouse/${CLICKHOUSE_DATABASE}/05876_qg"
create_queue qg '*/*/*/*.csv'
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KG}', 'processed',
        '{\"file_path\":\"${P}/date=2025-01-01/_/city=x/a.csv\",\"last_processed_timestamp\":0,\"last_exception\":\"\",\"retries\":0,\"processor_id\":\"\"}';
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KG}/processed', 'date=2025-01-01____city=x', '${P}/date=2025-01-01/_/city=x/a.csv';
"
upload "${P}/date=2025-01-01/_/city=x/a.csv" 70
upload "${P}/a/b/date=2025-01-01__city=x/a.csv" 71
flush qg "date=2025-01-01/_/city=x/a.csv"
create_mv qg
flush qg "a/b/date=2025-01-01__city=x/a.csv"
$CLICKHOUSE_CLIENT -q "DROP TABLE mv_qg SYNC; DETACH TABLE qg SYNC; ATTACH TABLE qg;"
create_mv qg
flush qg "date=2025-01-01/_/city=x/a.csv"
show qg

# Older versions read the bucket node as the position of `p=a"1` and `p=b"2`: a smaller file of such a partition must not move it back.
# A smaller file of another partition moves it back as before, otherwise `b/a.csv`, which has no partition, is skipped.
echo "Double quotes, smaller files after the bucket node of an older version"
P="${CLICKHOUSE_DATABASE}_05876_qh"
KH="/clickhouse/${CLICKHOUSE_DATABASE}/05876_qh"
create_queue qh '*/*.csv'
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KH}', 'processed',
        format('{{\"file_path\":{},\"last_processed_timestamp\":0,\"last_exception\":\"\",\"retries\":0,\"processor_id\":\"\"}}',
            toJSONString('${P}/p=b\"2/a.csv'));
"
upload "${P}/p=b\"2/a.csv" 80
flush qh 'p=b"2/a.csv'
create_mv qh
upload "${P}/p=a\"1/a.csv" 81
flush qh 'p=a"1/a.csv'
bucket qh
upload "${P}/a=1/a.csv" 82
flush qh 'a=1/a.csv'
bucket qh
upload "${P}/b/a.csv" 83
flush qh 'b/a.csv'
show qh

# In `z"/p=a` older versions found no hive part, in `a/p=a` they found `p=a`: these are two partitions.
echo "A double quote before the hive part"
P="${CLICKHOUSE_DATABASE}_05876_qi"
KI="/clickhouse/${CLICKHOUSE_DATABASE}/05876_qi"
create_queue qi
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (path, name, value) SELECT '${KI}', 'processed',
        format('{{\"file_path\":{},\"last_processed_timestamp\":0,\"last_exception\":\"\",\"retries\":0,\"processor_id\":\"\"}}',
            toJSONString('${P}/z\"/p=a/a.csv'));
"
upload "${P}/z\"/p=a/a.csv" 90
flush qi 'z"/p=a/a.csv'
create_mv qi
upload "${P}/a/p=a/a.csv" 91
flush qi 'a/p=a/a.csv'
$CLICKHOUSE_CLIENT -q "DROP TABLE mv_qi SYNC; DETACH TABLE qi SYNC; ATTACH TABLE qi;"
create_mv qi
flush qi 'z"/p=a/a.csv'
upload "${P}/a/p=a/b.csv" 92
flush qi 'a/p=a/b.csv'
show qi

$CLICKHOUSE_CLIENT -q "DROP TABLE dst_qa; DROP TABLE dst_qb; DROP TABLE dst_qc; DROP TABLE dst_qd; DROP TABLE dst_qe; DROP TABLE dst_qf; DROP TABLE dst_qg; DROP TABLE dst_qh; DROP TABLE dst_qi;"
