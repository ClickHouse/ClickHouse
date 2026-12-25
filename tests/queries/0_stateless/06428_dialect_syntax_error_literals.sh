#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: PromQL requires ANTLR4.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Use HTTP so the client does not parse the query or print it alongside the exception.
check_error()
{
    local response
    response=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&$1" --data-binary "$2")
    if [[ $response == *"$3"* && $response == *"position "* && $response != *"marker_06428"* ]]; then
        echo "$3"
    else
        echo "$response"
        exit 1
    fi
}

check_error 'dialect=kusto&enable_kusto_dialect=1' 'Customers | "marker_06428"' SYNTAX_ERROR
check_error 'dialect=logsql&enable_logsql_dialect=1&logsql_table=t' 'message:"marker_06428" | INVALID' SYNTAX_ERROR
check_error 'dialect=promql&promql_table=ts&promql_evaluation_time=1700000000' 'up{job="marker_06428"} +' CANNOT_PARSE_PROMQL_QUERY
