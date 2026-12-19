#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the delta-kernel library is not built in the fasttest configuration.
# Tag no-msan: the delta-kernel Rust library is not instrumented for msan.

# A DeltaLake scan can fail in the middle of its metadata iteration. The reader then retries the
# iteration once, but only for a stale-credentials error and only while no data file has been handed
# to the consumer yet, because replaying a batch would emit duplicate rows. See
# tryRefreshAndRetryScanState in src/Storages/ObjectStorage/DataLakes/DeltaLake/TableSnapshot.cpp.
# A local table has no credential provider that could vend fresh credentials, so in every case below
# the retry is declined and the original error code reaches the user. There are two distinct
# refusals and the test pins which input reaches which: the enqueue guard refuses before credentials
# are looked at, so it fires exactly when a file is enqueued, the other exactly when none is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A local Delta table is confined to the user files directory.
ROOT="${CLICKHOUSE_USER_FILES_UNIQUE}_delta_scan_retry"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"
mkdir -p "${ROOT}"

PROTOCOL='{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}'
METADATA='{"metaData":{"id":"scan-retry","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"a\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}'

# A real data file, so that a scan which enqueues one can be served instead of failing to open it.
${CLICKHOUSE_CLIENT} -q "SELECT number::Int64 AS a FROM numbers(3) FORMAT Parquet" > "${ROOT}/data.parquet"
DATA_SIZE="$(wc -c < "${ROOT}/data.parquet")"

# $1 = path inside the table, $2 = the file size as a JSON value
add_action() {
    echo "{\"add\":{\"path\":\"${1}\",\"size\":${2},\"modificationTime\":1700000000000,\"dataChange\":true,\"partitionValues\":{}}}"
}

# $1 = table name under ROOT. Creates the table directory with its own copy of the data file.
new_table() {
    mkdir -p "${ROOT}/${1}/_delta_log"
    cp "${ROOT}/data.parquet" "${ROOT}/${1}/data.parquet"
}

# $1 = table name under ROOT, $2 = commit version. The commit body is read from stdin.
commit() {
    cat > "${ROOT}/${1}/_delta_log/0000000000000000000${2}.json"
}

# $1 = table name under ROOT, $2 = the select expression
read_table() {
    ${CLICKHOUSE_CLIENT} -q "SELECT ${2} FROM deltaLakeLocal('${ROOT}/${1}')" 2>&1
}

# $1 = table name under ROOT, $2 = the error code name the user must see.
# The query itself has to fail: a non-zero client exit status and no result on stdout. A server log
# line that merely mentions the code is therefore not enough, and a read that succeeds with a short
# or empty result is reported as a failure. The two numbers are, for this query alone, how often the
# reader refused to retry because data files were already enqueued, and how often it refused because
# no fresh credentials appeared. They tell the two refusals apart.
expect_error() {
    local rows rc qid="${CLICKHOUSE_DATABASE}_${1}" err="${ROOT}/${1}.err"
    rows=$(${CLICKHOUSE_CLIENT} --query_id "${qid}" -q "SELECT sum(a) FROM deltaLakeLocal('${ROOT}/${1}')" 2>"${err}")
    rc=$?
    if [ "${rc}" -eq 0 ]; then
        echo "${1}: UNEXPECTED SUCCESS ${rows}"
        return
    elif [ -n "${rows}" ]; then
        echo "${1}: UNEXPECTED RESULT ${rows}"
        return
    elif ! grep -qF "${2}" "${err}"; then
        echo "${1}: MISSING ${2}"
        return
    fi
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS text_log"
    ${CLICKHOUSE_CLIENT} -q "SELECT '${1}: ${2}', countIf(message LIKE '%already enqueued for the consumer%'),
        countIf(message LIKE '%credential rotation produced fresh%')
        FROM system.text_log WHERE query_id = '${qid}' AND event_time > now() - INTERVAL 10 MINUTE"
}

# The healthy baseline: this fixture shape is readable and all three rows are decoded.
new_table healthy
{
    echo "${PROTOCOL}"
    echo "${METADATA}"
    add_action "data.parquet" "${DATA_SIZE}"
} | commit healthy 0
read_table healthy "sum(a), count()"

# A kernel error that carries no stale-credentials marker: the retry is declined on the message
# alone, before either refusal is reached, and the error reaches the user unchanged.
new_table other_error
{
    echo "${PROTOCOL}"
    echo "${METADATA}"
    add_action "data.parquet" '"NOT_A_NUMBER"'
} | commit other_error 0
expect_error other_error "DELTA_KERNEL_ERROR"

# A stale-credentials marker with nothing enqueued yet: the enqueue guard lets the retry through, it
# looks for fresh credentials, finds none for a local table, and refuses for that reason.
new_table nothing_enqueued
{
    echo "${PROTOCOL}"
    echo "${METADATA}"
    add_action "data.parquet" '"ExpiredToken"'
} | commit nothing_enqueued 0
expect_error nothing_enqueued "DELTA_KERNEL_ERROR"

# A stale-credentials marker after a data file was already enqueued: the newest commit is replayed
# first and hands one file to the consumer, then the older commit fails to parse. Replaying would
# duplicate that file, so the enqueue guard refuses before any credential refresh is attempted --
# the no-fresh-credentials refusal must therefore not appear for this query.
new_table already_enqueued
add_action "data.parquet" '"ExpiredToken"' | commit already_enqueued 0
{
    echo "${PROTOCOL}"
    echo "${METADATA}"
    add_action "data.parquet" "${DATA_SIZE}"
} | commit already_enqueued 1
expect_error already_enqueued "DELTA_KERNEL_ERROR"
