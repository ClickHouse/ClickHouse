#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.

# Lint of the committed `_delta_log` entries against the Delta protocol, duplicate INSERT, 0-row INSERT on a
# partitioned table (no version). The unpartitioned 0-row case is covered with its fix in
# https://github.com/ClickHouse/ClickHouse/pull/122092.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta_log_shape"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"

bootstrap() {
    local path="$1"
    local schema="$2"
    local partition_cols="$3"
    mkdir -p "${path}/_delta_log"
    cat > "${path}/_delta_log/00000000000000000000.json" <<EOF
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-$(basename "${path}")","format":{"provider":"parquet","options":{}},"schemaString":"${schema}","partitionColumns":${partition_cols},"configuration":{},"createdTime":1700000000000}}
EOF
}

versions() {
    (cd "$1/_delta_log" && ls -- *.json | tr '\n' ' ')
    echo
}

# Lint one commit file; UUIDs, timestamps and sizes are reduced to booleans or counts.
lint_commit() {
    local table="$1"
    local version="$2"
    local partition_cols="$3"   # ClickHouse array literal, e.g. ['p'] or []
    local log="${table}/_delta_log/${version}.json"
    echo "commit ${version}:"
    ${CLICKHOUSE_LOCAL} --query "
        WITH JSONExtractKeys(line) AS keys
        SELECT
            'actions: ' || arrayStringConcat(arraySort(groupArray(keys[1])), ','),
            'every line is a single action: ' || toString(min(length(keys) = 1)),
            'metaData actions: ' || toString(countIf(keys[1] = 'metaData')),
            'protocol actions: ' || toString(countIf(keys[1] = 'protocol'))
        FROM file('${log}', LineAsString)
        FORMAT TSVRaw
    " | tr '\t' '\n'
    ${CLICKHOUSE_LOCAL} --query "
        WITH
            JSONExtractString(line, 'add', 'path') AS path,
            JSONExtractKeys(line, 'add', 'partitionValues') AS pv_keys
        SELECT
            'add actions: ' || toString(count()),
            'relative paths: ' || toString(min(path NOT LIKE '/%' AND path NOT LIKE '%://%' AND path != '')),
            'partitionValues keys == partition columns: ' || toString(min(arraySort(pv_keys) = arraySort(${partition_cols}))),
            'dataChange: ' || toString(min(JSONExtractBool(line, 'add', 'dataChange'))),
            'modificationTime set: ' || toString(min(JSONExtractInt(line, 'add', 'modificationTime') > 0)),
            'size set: ' || toString(min(JSONExtractInt(line, 'add', 'size') > 0))
        FROM file('${log}', LineAsString)
        WHERE JSONHas(line, 'add')
        FORMAT TSVRaw
    " | tr '\t' '\n'
    # The committed partition values and the directory each file landed in (a null-equivalent value
    # is committed as JSON null and lands in __HIVE_DEFAULT_PARTITION__).
    ${CLICKHOUSE_LOCAL} --query "
        WITH decodeURLComponent(JSONExtractString(line, 'add', 'path')) AS path
        SELECT 'partitionValues: ' || JSONExtractRaw(line, 'add', 'partitionValues') || ' in ' || if(position(path, '/') = 0, '.', splitByChar('/', path)[1])
        FROM file('${log}', LineAsString)
        WHERE JSONHas(line, 'add')
        ORDER BY 1
        FORMAT TSVRaw
    "
    # Committed size must equal the object size; print the rows of each referenced file.
    ${CLICKHOUSE_LOCAL} --query "
        SELECT
            JSONExtractString(line, 'add', 'path'),
            JSONExtractInt(line, 'add', 'size')
        FROM file('${log}', LineAsString)
        WHERE JSONHas(line, 'add')
        ORDER BY 1
        FORMAT TSV
    " | while IFS=$'\t' read -r path size; do
        # add.path is URI-encoded (e.g. %20 for a space); decode it to locate the object.
        decoded=$(${CLICKHOUSE_LOCAL} --query "SELECT decodeURLComponent('${path}')")
        ${CLICKHOUSE_LOCAL} --query "
            SELECT
                'size matches object: ' || toString(any(_size) = ${size}),
                'rows in file: ' || toString(count())
            FROM file('${table}/${decoded}', Parquet)
            FORMAT TSVRaw
        " | tr '\t' '\n'
    done
}

SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}},{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}'

echo "==== unpartitioned"
UNPART="${ROOT}/unpart"
bootstrap "${UNPART}" "${SCHEMA}" '[]'
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    INSERT INTO FUNCTION deltaLakeLocal('${UNPART}') SELECT number AS id, 'p' || toString(number % 2) AS p FROM numbers(10);
"
echo "versions after one INSERT: $(versions "${UNPART}")"
lint_commit "${UNPART}" "00000000000000000001" "[]"

echo "-- the same INSERT again appends a second version with the same rows (not idempotent)"
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    INSERT INTO FUNCTION deltaLakeLocal('${UNPART}') SELECT number AS id, 'p' || toString(number % 2) AS p FROM numbers(10);
    SELECT count(), uniqExact(id) FROM deltaLakeLocal('${UNPART}');
"
echo "versions after two INSERTs: $(versions "${UNPART}")"

echo "==== partitioned by p (a value with a space exercises the URI encoding of add.path, a NULL the default partition)"
PART="${ROOT}/part"
bootstrap "${PART}" "${SCHEMA}" '["p"]'
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    INSERT INTO FUNCTION deltaLakeLocal('${PART}') SELECT number AS id, multiIf(number = 9, NULL, number % 2 = 0, 'even part', 'odd') AS p FROM numbers(10);
"
echo "versions after one INSERT: $(versions "${PART}")"
lint_commit "${PART}" "00000000000000000001" "['p']"

echo "-- a 0-row INSERT on a partitioned table: no version at all"
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    INSERT INTO FUNCTION deltaLakeLocal('${PART}') SELECT number AS id, 'p' AS p FROM numbers(10) WHERE 0;
    SELECT count() FROM deltaLakeLocal('${PART}');
"
echo "versions after a 0-row INSERT: $(versions "${PART}")"
echo "data files: $(find "${PART}" -name '*.parquet' | wc -l | tr -d ' ')"

checkpoints() {
    find "$1/_delta_log" -name '*.checkpoint.parquet' -printf '%f\n' | sed 's/^0*//; s/\.checkpoint\.parquet$//' | sort -n | tr '\n' ' '
    echo
}

echo "==== checkpoints: one every delta.checkpointInterval commits (10 by default)"
CKPT="${ROOT}/checkpoints"
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --allow_delta_lake_create_table=1 --query "
    CREATE TABLE t (c0 Int32) ENGINE = DeltaLakeLocal('${CKPT}', Parquet);
    $(for i in $(seq 1 25); do echo "INSERT INTO t VALUES (${i});"; done)
"
echo "checkpoints after 25 INSERTs: $(checkpoints "${CKPT}")"
${CLICKHOUSE_LOCAL} --query "SELECT '_last_checkpoint version: ' || toString(JSONExtractUInt(line, 'version')) FROM file('${CKPT}/_delta_log/_last_checkpoint', LineAsString)"

echo "-- the table reads back from the checkpoint once commits 0 to 20 are removed"
for v in $(seq 0 20); do rm "${CKPT}/_delta_log/$(printf '%020d' "${v}").json"; done
${CLICKHOUSE_LOCAL} --query "SELECT count(), sum(c0) FROM deltaLakeLocal('${CKPT}')"

echo "-- delta.checkpointInterval = 4"
INTERVAL4="${ROOT}/interval4"
mkdir -p "${INTERVAL4}/_delta_log"
cat > "${INTERVAL4}/_delta_log/00000000000000000000.json" <<EOF
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-interval4","format":{"provider":"parquet","options":{}},"schemaString":"${SCHEMA}","partitionColumns":[],"configuration":{"delta.checkpointInterval":"4"},"createdTime":1700000000000}}
EOF
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    $(for i in $(seq 1 9); do echo "INSERT INTO FUNCTION deltaLakeLocal('${INTERVAL4}') VALUES (${i}, 'p');"; done)
"
echo "checkpoints after 9 INSERTs: $(checkpoints "${INTERVAL4}")"
${CLICKHOUSE_LOCAL} --query "SELECT count(), sum(id) FROM deltaLakeLocal('${INTERVAL4}')"

echo "-- a failed checkpoint is logged and the INSERT still succeeds (a directory occupies the checkpoint path of version 2)"
FAILED="${ROOT}/failed_checkpoint"
mkdir -p "${FAILED}/_delta_log/00000000000000000002.checkpoint.parquet"
cat > "${FAILED}/_delta_log/00000000000000000000.json" <<EOF
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-failed","format":{"provider":"parquet","options":{}},"schemaString":"${SCHEMA}","partitionColumns":[],"configuration":{"delta.checkpointInterval":"2"},"createdTime":1700000000000}}
EOF
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --send_logs_level=error --query "
    $(for i in $(seq 1 4); do echo "INSERT INTO FUNCTION deltaLakeLocal('${FAILED}') VALUES (${i}, 'p');"; done)
" 2>&1 | grep -o 'Failed to write the checkpoint at version 2' | head -1
echo "versions: $(versions "${FAILED}")"
echo "checkpoint files: $(find "${FAILED}/_delta_log" -type f -name '*.checkpoint.parquet' -printf '%f\n' | sort | tr '\n' ' ')"
echo "data files: $(find "${FAILED}" -type f -name '*.parquet' -not -path '*/_delta_log/*' | wc -l | tr -d ' ')"
${CLICKHOUSE_LOCAL} --query "SELECT count(), sum(id) FROM deltaLakeLocal('${FAILED}')"
