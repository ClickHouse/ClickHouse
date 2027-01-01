#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# System logs whose columns have built-in codecs can be stored in an engine that refuses column codecs.

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}"

LOGS="asynchronous_metric_log error_log metric_log predicate_statistics_log query_metric_log"
LOGS_REGEXP="(${LOGS// /|})"

function run_with_engine()
{
    local engine=$1
    local query=$2
    local log
    {
        # The tables are created at startup, so a refused one stops the program at once.
        echo "<clickhouse><prepare_system_log_tables_on_startup>true</prepare_system_log_tables_on_startup>"
        for log in $LOGS; do
            echo "<${log}><database>system</database><table>${log}</table><engine>ENGINE = ${engine}</engine>"
            echo "<flush_interval_milliseconds>600000</flush_interval_milliseconds>"
            [[ $log == metric_log ]] && echo "<schema_type>transposed</schema_type>"
            echo "</${log}>"
        done
        echo "</clickhouse>"
    } > "${DATA_DIR}/${engine}.xml"
    $CLICKHOUSE_LOCAL --path "${DATA_DIR}/${engine}" --config-file "${DATA_DIR}/${engine}.xml" --query "$query"
}

CHECK_CODECS="
    SELECT t.engine, t.name, countIf(c.compression_codec != '') > 0 AS has_codecs
    FROM system.tables AS t INNER JOIN system.columns AS c ON c.database = t.database AND c.table = t.name
    WHERE t.database = 'system' AND match(t.name, '^${LOGS_REGEXP}$')
    GROUP BY ALL ORDER BY ALL;"

# Rows arrive, and the tables are not replaced.
function check_rows()
{
    local label=$1
    echo "
        SELECT throwIf(1); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
        SYSTEM FLUSH LOGS error_log;
        SELECT '${label}', 'error_log has the row', count() > 0 FROM system.error_log WHERE error = 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO';
        SELECT '${label}', 'renamed tables', count() FROM system.tables WHERE database = 'system' AND match(name, '^${LOGS_REGEXP}_[0-9]+$');"
}

run_with_engine StripeLog "${CHECK_CODECS} $(check_rows 'StripeLog, first start')"
run_with_engine StripeLog "$(check_rows 'StripeLog, second start')"
run_with_engine Log "${CHECK_CODECS}"

rm -rf "${DATA_DIR}"
