#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: uses a failpoint, so the test runs alone and is kept out of the fast test.
# Tag no-parallel: the failpoint is global and pauses the epilogue of any output format.

# A query killed while its output format writes the epilogue must fail. The parallel formatting drops the rows that
# are not written yet when it is cancelled, so a success would be an incomplete result without an error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP="output_format_pause_before_epilogue"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"

${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&query_id=${QUERY_ID}&wait_end_of_query=1&output_format_parallel_formatting=1" \
    -d "SELECT number FROM numbers(10) FORMAT TSV" > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers" &

$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE"
$CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '${QUERY_ID}' ASYNC FORMAT Null"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"
wait

grep -o -i 'X-ClickHouse-Exception-Code: [0-9]*' "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.headers"
