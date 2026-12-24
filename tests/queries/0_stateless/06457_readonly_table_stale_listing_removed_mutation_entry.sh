#!/usr/bin/env bash
# Tags: no-fasttest, no-shared-merge-tree, no-replicated-database
# Tag no-fasttest: requires S3
# Tag no-shared-merge-tree: does not support replication
# Tag no-replicated-database: plain rewritable should not be shared between replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A readonly disk that lists the object storage (`metadata_snapshot_enabled = 0`) keeps the cached file list of a directory
# on an incremental refresh, so it still lists a mutation entry that the live table removed after the disk loaded it.
# Attaching the readonly table again must still succeed.

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}_$(date +%s%N)/"
disk_args="type = s3_plain_rewritable, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse"
uuid=$(${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()")
writer_path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_writer"
rm -rf "${writer_path}"

function writer()
{
    ${CLICKHOUSE_LOCAL} --path "${writer_path}" --multiquery --query "$1"
}

writer "
CREATE DATABASE d ENGINE = Atomic;
CREATE TABLE d.t UUID '${uuid}' (key Int32, value String) ENGINE = MergeTree ORDER BY key SETTINGS disk = disk(${disk_args});
INSERT INTO d.t SELECT number, toString(number) FROM numbers(100);
ALTER TABLE d.t UPDATE value = toString(throwIf(key >= 0)) WHERE 1 SETTINGS mutations_sync = 0;
"

${CLICKHOUSE_CLIENT} -m --query "
DROP TABLE IF EXISTS reader SYNC;
ATTACH TABLE reader UUID '${uuid}' (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS disk = disk(readonly = true, name = '${CLICKHOUSE_TEST_UNIQUE_NAME}_reader_$(date +%s%N)', ${disk_args}, metadata_snapshot_enabled = 0);
SELECT count(), (SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'reader') FROM reader;
DETACH TABLE reader;
"

writer "KILL MUTATION WHERE database = 'd' AND table = 't' SYNC FORMAT Null;"

${CLICKHOUSE_CLIENT} -m --query "
ATTACH TABLE reader;
SELECT count(), (SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'reader') FROM reader;
SET ignore_drop_queries_probability = 0;
DROP TABLE reader SYNC;
"

writer "DROP TABLE d.t SYNC;"
rm -rf "${writer_path}"
