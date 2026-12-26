#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# Tag no-fasttest: uses a failpoint, so the test runs alone and is kept out of the fast test.
# Tag no-parallel: the failpoint is global and pauses the epilogue of any parallel formatting.

# A query killed while its output format writes the epilogue must fail. The parallel formatting drops the rows that
# are not written yet when it is cancelled, so a success would be an incomplete result without an error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FP="output_format_pause_before_epilogue"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}"
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.out"

function kill_at_epilogue()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FP PAUSE"
    $CLICKHOUSE_CLIENT --query "KILL QUERY WHERE query_id = '$1' ASYNC FORMAT Null"
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $FP"
    wait
}

# Buffered response: the error replaces the result.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&query_id=${QUERY_ID}&wait_end_of_query=1&output_format_parallel_formatting=1" \
    -d "SELECT number FROM numbers(10) FORMAT TSV" > "$OUT" &
kill_at_epilogue "${QUERY_ID}"
grep -o -i 'X-ClickHouse-Exception-Code: [0-9]*' "$OUT"

# Streamed response with the exception written in the output format: the format is already finalized when the query
# fails, so the error must still reach the body.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $FP"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&query_id=${QUERY_ID}_json&output_format_parallel_formatting=1&http_write_exception_in_output_format=1" \
    -d "SELECT number FROM numbers(10) FORMAT JSON" > "$OUT" 2>/dev/null &
kill_at_epilogue "${QUERY_ID}_json"
grep -q 'QUERY_WAS_CANCELLED' "$OUT" && echo "QUERY_WAS_CANCELLED in the body"

rm -f "$OUT"
