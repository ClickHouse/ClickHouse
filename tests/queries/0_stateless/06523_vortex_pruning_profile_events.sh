#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_USER_FILES_UNIQUE}.vortex"

# A split has at most 100 000 rows.
$CLICKHOUSE_LOCAL -q "
    INSERT INTO FUNCTION file('$DATA_FILE', 'Vortex')
    SELECT number AS n, number % 1000 * 2 AS even FROM numbers(300000)"

report_events() {
    echo "$1"
    for preserve_order in 0 1; do
        $CLICKHOUSE_LOCAL --input_format_vortex_preserve_order $preserve_order -q "
            SELECT count() FROM file('$DATA_FILE', 'Vortex') WHERE $1 FORMAT Null;
            WITH (SELECT sumMap(map(event, value)) FROM system.events) AS events
            SELECT
                events['VortexPrunedFiles'] AS pruned_files,
                events['VortexScanSplits'] AS splits,
                events['VortexScanEmptySplits'] >= 2 AS has_empty_splits,
                events['VortexPrunedSplits'] = events['VortexScanEmptySplits'] AS all_empty_splits_are_pruned
            FORMAT TSKV"
    done
}

report_events "n = 42"
report_events "n = 1000000"
report_events "even = 3"

$CLICKHOUSE_LOCAL -q "
    SELECT sum(n) FROM file('$DATA_FILE', 'Vortex');
    SELECT event FROM system.events WHERE event IN ('VortexFooterReadMicroseconds', 'VortexDecodeMicroseconds') AND value > 0 ORDER BY event"

echo "A failed query"
query_id="${CLICKHOUSE_DATABASE}_vortex_pruning_failed"
$CLICKHOUSE_CLIENT --input_format_vortex_preserve_order 1 --query_id "$query_id" -q "
    SELECT throwIf(n = 250000) FROM file('$DATA_FILE', 'Vortex') WHERE n = 250000" 2>&1 | grep -o -m1 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO'
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT
        ProfileEvents['VortexScanEmptySplits'] >= 2 AS has_empty_splits,
        ProfileEvents['VortexPrunedSplits'] = ProfileEvents['VortexScanEmptySplits'] AS all_empty_splits_are_pruned
    FROM system.query_log
    WHERE event_date >= yesterday() AND query_id = '$query_id' AND type = 'ExceptionWhileProcessing' AND current_database = currentDatabase()
    FORMAT TSKV"

rm "$DATA_FILE"
