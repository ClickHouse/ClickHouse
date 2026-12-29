#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.vortex"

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
                events['VortexPrunedSplits'] = events['VortexScanEmptySplits'] AS all_empty_splits_are_pruned,
                events['VortexUsedBytes'] > 0 AS has_used_bytes
            FORMAT TSKV"
    done
}

report_events "n = 42"
report_events "n = 1000000"
report_events "even = 3"

$CLICKHOUSE_LOCAL -q "
    SELECT sum(n) FROM file('$DATA_FILE', 'Vortex');
    SELECT event FROM system.events WHERE event IN ('VortexFooterReadMicroseconds', 'VortexDecodeMicroseconds') AND value > 0 ORDER BY event"

rm "$DATA_FILE"
