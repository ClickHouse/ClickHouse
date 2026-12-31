#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The set of `key IN (SELECT ...)` is built while the query is planned, because `key` is the primary key.
# The subquery reads 10 rows in 10 blocks, then the table gives 10 rows more.
# With `interactive_delay = 0`, the response starts at the first block. With one hour, it starts after the planning.

# The runner randomizes both `http_*` settings, and each of them can hold the response back.
URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&http_write_exception_in_output_format=1"
AT_ONCE=0
ONE_HOUR=3600000000

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_set_progress (key UInt64) ENGINE = MergeTree ORDER BY key;
    INSERT INTO t_set_progress SELECT number FROM numbers(10);
"

function query()
{
    local columns=$1 subquery=$2 interactive_delay=$3 format=$4

    # Without the local plan, only the replicas build the set.
    echo "
        SELECT ${columns} FROM t_set_progress WHERE key IN (${subquery})
        SETTINGS max_threads = 1, max_block_size = 1, interactive_delay = ${interactive_delay}, parallel_replicas_local_plan = 1
        FORMAT ${format}"
}

function run()
{
    local url_params=$5

    ${CLICKHOUSE_CURL} -sS -i "${URL}${url_params}" -d "$(query "$@")"
}

# Only the body: `X-ClickHouse-Summary` has `read_rows` too.
function read_rows()
{
    awk 'in_body; /^\r?$/ { in_body = 1 }' <<< "$1" | grep -a -o -E '"read_rows":"?[0-9]+' | grep -o -E '[0-9]+$'
}

function print_check()
{
    # shellcheck disable=SC2015
    (( $2 )) && echo "$1: OK" || echo "$1: FAIL"
}

SUBQUERY="SELECT number FROM numbers(10)"

for format in JSONEachRowWithProgress JSONStringsEachRowWithProgress JSONCompactEachRowWithProgress JSONCompactStringsEachRowWithProgress
do
    echo "--- $format"
    response=$(run "key" "$SUBQUERY" $AT_ONCE $format)
    print_check "progress before the set is ready" "$(read_rows "$response" | head -n1) < 10"
    print_check "total" "$(read_rows "$response" | tail -n1) >= 20"
    echo "meta: $(grep -c '^{"meta"' <<< "$response"), rows: $(grep -c '^{"row"' <<< "$response")"
    grep -i -o -E '^(X-ClickHouse-Format: \w+|Connection: \S+)' <<< "$response" | sort

    response=$(run "key" "$SUBQUERY" $ONE_HOUR $format)
    print_check "total, the response starts after the planning" "$(read_rows "$response" | tail -n1) >= 20"
done

echo "--- framing"
response=$(run "key AS x, key AS y" "$SUBQUERY" $AT_ONCE Chart "&framing_output_format=EventStream")
print_check "progress before the set is ready" "$(read_rows "$response" | head -n1) < 10"
grep -E '^event: (progress|data)' <<< "$response" | uniq | head -n2

echo "--- an error in the subquery"
SUBQUERY="SELECT number FROM numbers(10) WHERE throwIf(number = 9, 'Error in the subquery') = 0"
for interactive_delay in $AT_ONCE $ONE_HOUR
do
    response=$(run "key" "$SUBQUERY" "$interactive_delay" JSONEachRowWithProgress)
    grep -o -E '^HTTP/1.1 [0-9]+' <<< "$response"
    grep -E '^\{"exception"' <<< "$response" | grep -o 'Error in the subquery' | head -n1
done
# A response to `HEAD` has no body for the error, so it does not start early.
${CLICKHOUSE_CURL} -sS -I -G "${URL}" --data-urlencode "query=$(query "key" "$SUBQUERY" $AT_ONCE JSONEachRowWithProgress)" | grep -o -E '^HTTP/1.1 [0-9]+'

echo "--- a format that the framing rejects"
response=$(run "key" "SELECT number FROM numbers(10)" $AT_ONCE JSONEachRowWithProgress "&framing_output_format=EventStream")
grep -o -E '^HTTP/1.1 [0-9]+' <<< "$response"
grep -o 'is not compatible with framing formats' <<< "$response" | head -n1

$CLICKHOUSE_CLIENT -q "DROP TABLE t_set_progress"
