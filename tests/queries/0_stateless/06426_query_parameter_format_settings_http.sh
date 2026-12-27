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

echo "SETTINGS binds the parameter and the format setting, no URL parameters"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" \
    -d "SELECT {dt:DateTime('UTC')} SETTINGS param_dt = '2026-02-03T21:03:24Z', date_time_input_format = 'best_effort'"

echo "parameterized setting bound by SETTINGS, with an unrelated URL parameter"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_unused=1" \
    -d "SELECT getSetting('max_threads') SETTINGS param_n = '2', max_threads = {n:UInt64}"

echo "parameterized query setting next to an engine setting in CREATE DATABASE"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_threads=2" \
    -d "CREATE DATABASE ${CLICKHOUSE_DATABASE}_06426 ENGINE = Atomic SETTINGS lazy_load_tables = 1, max_threads = {threads:UInt64}"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT count() FROM system.databases WHERE name = '${CLICKHOUSE_DATABASE}_06426'"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP DATABASE ${CLICKHOUSE_DATABASE}_06426"
