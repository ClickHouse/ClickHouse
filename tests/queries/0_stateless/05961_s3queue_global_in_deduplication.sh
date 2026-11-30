#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-parallel
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: the data can be inserted on a different node

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

S3_PATH="test/${CLICKHOUSE_DATABASE}_05961"

$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${S3_PATH}/data.csv', format = CSV)
    SELECT number FROM numbers(10) SETTINGS s3_truncate_on_insert = 1;

    CREATE TABLE queue (x UInt64)
    ENGINE = S3Queue('http://localhost:11111/${S3_PATH}/*.csv', 'CSV')
    SETTINGS keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/05961_s3queue', mode = 'ordered', commit_on_select = 1;
"

$CLICKHOUSE_CLIENT --stream_like_engine_allow_direct_select 1 --prefer_localhost_replica 0 -q "
    SELECT number FROM remote('127.0.0.2', numbers(100)) WHERE number GLOBAL IN (SELECT x FROM queue) ORDER BY number;
"

$CLICKHOUSE_CLIENT -q "DROP TABLE queue SYNC"
