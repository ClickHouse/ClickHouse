#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Query parameter values must be parsed with the effective format settings of the query over HTTP,
# including the query's own `SETTINGS` clause, which overrides the settings of the URL.

echo "SETTINGS best_effort overrides URL basic"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_dt=2026-02-03T21:03:24Z&date_time_input_format=basic" \
    -d "SELECT {dt:DateTime('UTC')} SETTINGS date_time_input_format = 'best_effort'"

echo "SETTINGS basic overrides URL best_effort"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_dt=2026-02-03T21:03:24Z&date_time_input_format=best_effort" \
    -d "SELECT {dt:DateTime('UTC')} SETTINGS date_time_input_format = 'basic'" | grep -o -m1 'BAD_QUERY_PARAMETER'

echo "URL setting without SETTINGS clause"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_dt=2026-02-03T21:03:24Z&date_time_input_format=best_effort" \
    -d "SELECT {dt:DateTime('UTC')}"
