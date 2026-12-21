#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: pauses a merge at a server-wide failpoint

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

on_exit() {
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT merge_text_indexes_task_pause_before_reading_headers" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.t_text_index_cancel" 2>/dev/null
}
trap on_exit EXIT

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT merge_text_indexes_task_pause_before_reading_headers"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${CLICKHOUSE_DATABASE}.t_text_index_cancel
    (
        id UInt64,
        s String,
        INDEX idx s TYPE text(tokenizer = splitByNonAlpha)
    )
    ENGINE = MergeTree ORDER BY id
"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.t_text_index_cancel"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${CLICKHOUSE_DATABASE}.t_text_index_cancel SELECT number, concat('token', toString(number)) FROM numbers(1000)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${CLICKHOUSE_DATABASE}.t_text_index_cancel SELECT number + 1000, concat('token', toString(number + 1000)) FROM numbers(1000)"

optimize_output="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_optimize_output.txt"

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT merge_text_indexes_task_pause_before_reading_headers"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.t_text_index_cancel"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${CLICKHOUSE_DATABASE}.t_text_index_cancel FINAL" > "$optimize_output" 2>&1 &
optimize_pid=$!

${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT merge_text_indexes_task_pause_before_reading_headers PAUSE"

# The merge is paused after it opened the segments: cancel it, then let it continue.
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES ${CLICKHOUSE_DATABASE}.t_text_index_cancel"
${CLICKHOUSE_CLIENT} --query "SYSTEM NOTIFY FAILPOINT merge_text_indexes_task_pause_before_reading_headers"
wait $optimize_pid

echo "--- cancelled merge ---"
grep -q "ABORTED" "$optimize_output" && echo 1 || echo 0
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.parts WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't_text_index_cancel' AND active"

echo "--- next merge ---"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES ${CLICKHOUSE_DATABASE}.t_text_index_cancel"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${CLICKHOUSE_DATABASE}.t_text_index_cancel FINAL"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.parts WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't_text_index_cancel' AND active"
${CLICKHOUSE_CLIENT} --query "SELECT id FROM ${CLICKHOUSE_DATABASE}.t_text_index_cancel WHERE hasAnyTokens(s, ['token42', 'token1500']) ORDER BY id SETTINGS force_data_skipping_indices = 'idx'"

rm -f "$optimize_output"
