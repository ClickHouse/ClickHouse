#!/usr/bin/env bash
# Tags: no-parallel-replicas

# The cost check of the text index pattern dictionary scan weighs the scan, which reads each token once for all
# patterns, against filtering the rows, which evaluates every pattern separately. With many patterns (more than the
# automata budget covers, so the dictionary is scanned as a whole), the scan is cheaper than filtering the rows and must
# not be skipped, also for a wide part, where the cost check knows the size of the column.
# Every value is stored twice, so the rows take twice the bytes of the dictionary tokens: with a single copy, the
# decoded tokens are about as large as the column (e.g. with `serialization_info_version = 'basic'`), and the cost
# check is at its tipping point.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS tab;
CREATE TABLE tab (id UInt64, body String, INDEX idx body TYPE text(tokenizer = array, dictionary_block_size = 128))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO tab SELECT number, concat(if(number % 1000 = 0, 'service', 'unrelated'), toString(number % 100000), 'error') FROM numbers(200000);
OPTIMIZE TABLE tab FINAL;
"

WHERE=$(for i in $(seq 1 400); do printf "body LIKE 'service%%a________%d' OR " "$i"; done)
WHERE="${WHERE} body LIKE 'service1000error'"

SETTINGS="use_query_condition_cache = 0, optimize_rewrite_like_perfect_affix = 0, use_text_index_like_evaluation_by_dictionary_scan = 1"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM tab WHERE ${WHERE} SETTINGS ${SETTINGS}, log_comment = '06137_many_patterns'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM tab WHERE ${WHERE} SETTINGS ${SETTINGS}, use_skip_indexes = 0"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT ProfileEvents['TextIndexPatternScanSkippedByCost'] AS scan_skipped, ProfileEvents['SelectedMarks'] AS selected_marks
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND log_comment = '06137_many_patterns'
    AND event_date >= yesterday() AND event_time >= now() - 600"

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
