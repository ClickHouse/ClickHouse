#!/usr/bin/env bash
# Tags: replica

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

DB="ddl_worker_parser_settings_rdb_05055_${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE="ddl_worker_parser_settings_replicated_database_05055"
ZK_PATH="/clickhouse/databases/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${DB}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP DATABASE IF EXISTS ${DB} SYNC" >/dev/null 2>&1 || true
    ${CLICKHOUSE_KEEPER_CLIENT} --query "rmr ${ZK_PATH}" >/dev/null 2>&1 || true
}

cleanup
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query \
    "CREATE DATABASE ${DB} ENGINE = Replicated('${ZK_PATH}', '{shard}', '{replica}')"

# The replicated log stores the SQL and the session settings on separate lines.
for spelling in session enable allow_experimental; do
    dialect_settings=""
    if [[ ${spelling} != session ]]; then
        dialect_settings="${spelling}_kusto_dialect = 1, ${spelling}_prql_dialect = DEFAULT, ${spelling}_polyglot_dialect = 1,"
    fi

    ${CLICKHOUSE_CLIENT} \
        --distributed_ddl_output_mode=none \
        --allow_experimental_kusto_dialect=1 \
        --allow_experimental_prql_dialect=1 \
        --allow_experimental_polyglot_dialect=1 \
        --enable_json_ast_dialect=1 \
        --enable_logsql_dialect=1 \
        --logsql_database=logsql_database_from_context \
        --logsql_table=logsql_table_from_context \
        --logsql_time_column=timestamp_from_context \
        --logsql_message_column=message_from_context \
        --implicit_select=1 \
        --allow_settings_after_format_in_insert=1 \
        --join_use_nulls=1 \
        --query "CREATE TABLE ${DB}.${TABLE}_${spelling} ENGINE = Memory AS SELECT 1 AS value
            SETTINGS
                ${dialect_settings}
                enable_json_ast_dialect = 1,
                enable_logsql_dialect = 1,
                logsql_database = 'logsql_database_from_query',
                logsql_table = 'logsql_table_from_query',
                logsql_time_column = 'timestamp_from_query',
                logsql_message_column = 'message_from_query',
                implicit_select = 1,
                allow_settings_after_format_in_insert = 1,
                database = 'system',
                join_use_nulls = 1"
done

echo "queued settings"
${CLICKHOUSE_CLIENT} --query "
    WITH
        [
            'enable_kusto_dialect',
            'enable_prql_dialect',
            'enable_polyglot_dialect',
            'allow_experimental_kusto_dialect',
            'allow_experimental_prql_dialect',
            'allow_experimental_polyglot_dialect',
            'enable_json_ast_dialect',
            'enable_logsql_dialect',
            'logsql_database',
            'logsql_table',
            'logsql_time_column',
            'logsql_message_column'
        ] AS parser_settings,
        ['implicit_select', 'allow_settings_after_format_in_insert', 'join_use_nulls'] AS semantic_settings,
        extract(value, '(?m)^settings: (.*)$') AS session_settings,
        extract(value, '(?m)^query: (.*)$') AS query_text
    SELECT
        count() = 3,
        countIf(NOT arrayExists(setting -> position(session_settings, setting) > 0, parser_settings)) = count(),
        countIf(position(session_settings, 'database =') > 0) = 0,
        countIf(arrayAll(setting -> position(session_settings, setting) > 0, semantic_settings)) = count(),
        countIf(position(query_text, ' database = ') > 0 AND position(query_text, 'logsql_database_from_query') > 0) = count(),
        countIf(position(query_text, 'prql_dialect = DEFAULT') > 0) = 2
    FROM system.zookeeper
    WHERE path = '${ZK_PATH}/log'
        AND startsWith(name, 'query-')
        AND position(value, '${TABLE}') > 0
"

for setting_source in query session; do
    settings_clause=""
    session_value=1
    if [[ ${setting_source} == query ]]; then
        session_value=0
        settings_clause="SETTINGS implicit_select = 1, allow_settings_after_format_in_insert = 1"
    fi
    table="${DB}.ddl_parser_replicated_${setting_source}"

    ${CLICKHOUSE_CLIENT} --implicit_select="${session_value}" --allow_settings_after_format_in_insert="${session_value}" \
        --distributed_ddl_output_mode=throw --query "
            CREATE TABLE ${table} ENGINE = Memory AS SELECT
                formatQueryOrNull('1 + 1') AS formatted,
                JSONHas(parseQueryToJSON('INSERT INTO t SELECT 1 FORMAT Null SETTINGS max_threads = 1'), 'settings_ast') AS parsed_settings
            ${settings_clause}" >/dev/null
    ${CLICKHOUSE_CLIENT} --query "SELECT '${setting_source}', 'replicated', formatted, parsed_settings FROM ${table}"
done
