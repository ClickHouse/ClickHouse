#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# no-parallel: the failpoints are process-wide.

# Two reads of one query that share the file list of a Hudi table share it when it is empty too: the table has
# no base file at the first read, and its first base file is published before the second read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="06016_hudi_first_base_file/${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}"
ENGINE_PATH="${TABLE_PATH}/engine"
FUNCTION_PATH="${TABLE_PATH}/function"
TABLE="t_${CLICKHOUSE_DATABASE}"
FUNCTION="hudi(s3_conn, filename='${FUNCTION_PATH}/', structure='id Int64')"
OUTPUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT hudi_pause_before_iterate"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT hudi_pause_in_listing_data_files"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${TABLE}"
    rm -f "${OUTPUT}"
}
trap cleanup EXIT

function put_text()
{
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='$1', format='RawBLOB')
        SETTINGS s3_truncate_on_insert = 1
        SELECT '$2'"
}

function publish_first_commit()
{
    put_text "$1/.hoodie/20260101000000000.commit" "{}"
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='$1/0000_1-0-1_20260101000000000.parquet')
        SETTINGS s3_truncate_on_insert = 1
        SELECT toInt64(1) AS id"
}

function read_twice()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT arraySort(groupArray(rows))
        FROM (SELECT count() AS rows FROM $1 UNION ALL SELECT count() FROM $1)"
}

function read_twice_while_first_base_file_arrives()
{
    local source=$1 path=$2
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT hudi_pause_before_iterate"
    read_twice "${source}" > "${OUTPUT}" 2>&1 &
    local pid=$!
    ${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT hudi_pause_before_iterate PAUSE"

    # The first read is held in its listing while the failpoint is enabled again for the second read.
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT hudi_pause_in_listing_data_files"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT hudi_pause_before_iterate"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT hudi_pause_in_listing_data_files PAUSE"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT hudi_pause_before_iterate"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT hudi_pause_in_listing_data_files"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT FAILPOINT hudi_pause_before_iterate PAUSE"

    publish_first_commit "${path}"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT hudi_pause_before_iterate"
    wait "${pid}"
    cat "${OUTPUT}"
}

put_text "${ENGINE_PATH}/.hoodie/hoodie.properties" 'hoodie.timeline.layout.version=1\n'
put_text "${FUNCTION_PATH}/.hoodie/hoodie.properties" 'hoodie.timeline.layout.version=1\n'
${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS ${TABLE};
    CREATE TABLE ${TABLE} (id Int64) ENGINE = Hudi(s3_conn, filename='${ENGINE_PATH}/')"

echo "Hudi engine, first base file published between the two reads"
read_twice_while_first_base_file_arrives "${TABLE}" "${ENGINE_PATH}"
echo "Hudi engine, next query"
read_twice "${TABLE}"

echo "hudi function, first base file published between the two reads"
read_twice_while_first_base_file_arrives "${FUNCTION}" "${FUNCTION_PATH}"
echo "hudi function, next query"
read_twice "${FUNCTION}"
