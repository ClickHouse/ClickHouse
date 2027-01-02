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

echo "SETTINGS of the SELECT in CREATE TABLE ... AS SELECT"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_dt=2026-02-03T21:03:24Z&date_time_input_format=basic" \
    -d "CREATE TABLE t_06426_ctas ENGINE = Memory AS SELECT {dt:DateTime('UTC')} AS dt SETTINGS date_time_input_format = 'best_effort'"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT dt FROM t_06426_ctas"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP TABLE t_06426_ctas"

echo "query setting mixed into the engine SETTINGS of CREATE TABLE"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_dt=2026-02-03T21:03:24Z&date_time_input_format=basic" \
    -d "CREATE TABLE t_06426_default (x UInt8, d DateTime('UTC') DEFAULT {dt:DateTime('UTC')}) ENGINE = Memory SETTINGS date_time_input_format = 'best_effort'"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "INSERT INTO t_06426_default (x) VALUES (1)"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT x, d FROM t_06426_default"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP TABLE t_06426_default"

echo "settings profile in SETTINGS"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "CREATE SETTINGS PROFILE p_06426_${CLICKHOUSE_DATABASE} SETTINGS date_time_input_format = 'best_effort'"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_dt=2026-02-03T21:03:24Z&date_time_input_format=basic" \
    -d "SELECT {dt:DateTime('UTC')} SETTINGS profile = 'p_06426_${CLICKHOUSE_DATABASE}'"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP SETTINGS PROFILE p_06426_${CLICKHOUSE_DATABASE}"

echo "native client: parameterized destination of INSERT SELECT with an external table"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_06426_dst (d DateTime('UTC')) ENGINE = Memory"
printf '1\n' | ${CLICKHOUSE_CLIENT} --date_time_input_format=best_effort --param_target=t_06426_dst --param_dt=2026-02-03T21:03:24Z \
    --query "INSERT INTO {target:Identifier} SELECT {dt:DateTime('UTC')} FROM ext" \
    --external --name ext --structure 'x UInt8' --format TSV --file -
${CLICKHOUSE_CLIENT} -q "SELECT d FROM t_06426_dst"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_06426_dst"
