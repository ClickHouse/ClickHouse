#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# Tag no-msan: the Delta Lake kernel (Rust) is not built with MSan, so `deltaLakeLocal` is absent

# The engine predicate of the change data feed, read with the native reader of the transaction log
# (`enable_delta_lake_native_metadata_reader`). Of the three files that version 1 adds, `a.parquet` is skipped
# by its per-file statistics, which bound `id` away from the predicate, `b.parquet` is kept by its statistics,
# and `c.parquet` has no statistics, so it is never skipped. Version 2 removes `b.parquet` with a `remove`
# action without the optional `size` field, and the rows of that file must still come back as deleted.
# Per-file statistics and the fields of `remove`: the Delta Lake protocol,
# https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics and
# https://github.com/delta-io/delta/blob/master/PROTOCOL.md#remove-file
# The skipping must not change the rows, so the query is repeated without the engine predicate;
# `DeltaLakeScannedFiles` counts the files which are left to read after the skipping.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

ROOT="${CLICKHOUSE_USER_FILES_UNIQUE}_cdf_stats_skipping"
trap 'rm -rf "${ROOT}"' EXIT
rm -rf "${ROOT}"
mkdir -p "${ROOT}/_delta_log"

${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${ROOT}/a.parquet', Parquet, 'id Int64') SELECT number FROM numbers(5);
    INSERT INTO FUNCTION file('${ROOT}/b.parquet', Parquet, 'id Int64') SELECT 198 + number FROM numbers(6);
    INSERT INTO FUNCTION file('${ROOT}/c.parquet', Parquet, 'id Int64') SELECT 300 + number FROM numbers(5);
" < /dev/null

# Each data file is opened with the size that its `add` action records.
A=$(stat -c%s "${ROOT}/a.parquet")
B=$(stat -c%s "${ROOT}/b.parquet")
C=$(stat -c%s "${ROOT}/c.parquet")

# A hand-written log: the Delta Lake writer of ClickHouse emits neither per-column statistics,
# nor an `add` action without statistics, nor a `remove` action without `size`.
cat > "${ROOT}/_delta_log/00000000000000000000.json" <<JSON
{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"writerFeatures":["changeDataFeed"]}}
{"metaData":{"id":"cdf_stats_skipping","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{"delta.enableChangeDataFeed":"true"}}}
JSON
cat > "${ROOT}/_delta_log/00000000000000000001.json" <<JSON
{"add":{"path":"a.parquet","partitionValues":{},"size":${A},"modificationTime":1700000001000,"dataChange":true,"stats":"{\"numRecords\":5,\"minValues\":{\"id\":0},\"maxValues\":{\"id\":4},\"nullCount\":{\"id\":0}}"}}
{"add":{"path":"b.parquet","partitionValues":{},"size":${B},"modificationTime":1700000001000,"dataChange":true,"stats":"{\"numRecords\":6,\"minValues\":{\"id\":198},\"maxValues\":{\"id\":203},\"nullCount\":{\"id\":0}}"}}
{"add":{"path":"c.parquet","partitionValues":{},"size":${C},"modificationTime":1700000001000,"dataChange":true}}
JSON
cat > "${ROOT}/_delta_log/00000000000000000002.json" <<JSON
{"remove":{"path":"b.parquet","deletionTimestamp":1700000002000,"dataChange":true}}
JSON

# changes <delta_lake_enable_engine_predicate>
function changes()
{
    ${CLICKHOUSE_CLIENT} --enable_delta_lake_native_metadata_reader 1 --delta_lake_snapshot_start_version 1 \
        --delta_lake_enable_engine_predicate "$1" --query "
        SELECT _commit_version, _change_type, count(), min(id), max(id)
        FROM deltaLakeLocal('${ROOT}') WHERE id >= 200 GROUP BY ALL ORDER BY ALL
        SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1'" < /dev/null
}

echo '-- the changes of the versions 1 and 2 for id >= 200'
WITH_SKIPPING=$(changes 1)
echo "${WITH_SKIPPING}"
if [ "${WITH_SKIPPING}" == "$(changes 0)" ]
then
    echo 'the same rows without the engine predicate'
else
    echo 'different rows without the engine predicate'
fi

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log" < /dev/null
echo '-- the files which are left to read after the skipping'
${CLICKHOUSE_CLIENT} --query "
    SELECT 'delta_lake_enable_engine_predicate = ' || replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''),
        ProfileEvents['DeltaLakeScannedFiles']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND startsWith(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_')
    ORDER BY log_comment" < /dev/null
