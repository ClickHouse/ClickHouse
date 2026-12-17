#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-random-detach
# no-random-detach: `SYSTEM WAIT FAILPOINT` can detach the table while the background `OPTIMIZE` looks it up, then it waits forever.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The MergeParts metric must count only the source parts of the merges listed in system.merges,
# also while a merge is merging its projections.

on_exit() {
    ${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause" 2>/dev/null
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.t_merge_parts_proj" 2>/dev/null
}
trap on_exit EXIT

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_merge_parts_proj (key UInt64, value String)
    ENGINE = MergeTree ORDER BY key
    SETTINGS index_granularity = 64,
        enable_block_number_column = 0,
        enable_block_offset_column = 0
"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES t_merge_parts_proj"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE t_merge_parts_proj ADD PROJECTION p_agg (SELECT key, count() GROUP BY key)"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE t_merge_parts_proj ADD PROJECTION p_val (SELECT * ORDER BY value)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_merge_parts_proj SELECT number, toString(number) FROM numbers(500)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_merge_parts_proj SELECT number + 500, toString(number) FROM numbers(500)"

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT merge_task_projection_stage_pause"
${CLICKHOUSE_CLIENT} --query "SYSTEM START MERGES t_merge_parts_proj"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE t_merge_parts_proj FINAL" &
optimize_pid=$!

${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT merge_task_projection_stage_pause PAUSE"

${CLICKHOUSE_CLIENT} --query "
    SELECT length(source_part_names) FROM system.merges
    WHERE database = currentDatabase() AND table = 't_merge_parts_proj' AND NOT is_mutation
"

# The metric and system.merges are not read atomically, so a merge starting or ending between the two reads
# can make one sample disagree; it is enough that one of 10 samples agrees.
check_metric_matches_merges() {
    for _ in {1..10}; do
        echo "SELECT (SELECT value FROM system.metrics WHERE name = 'MergeParts') = (SELECT sum(length(source_part_names)) FROM system.merges);"
    done | ${CLICKHOUSE_CLIENT} | awk '$1 == 1 { agreed = 1 } END { print agreed + 0 }'
}

check_metric_matches_merges

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT merge_task_projection_stage_pause"
wait $optimize_pid

# The finished merge is no longer listed, so its parts must be subtracted from the metric again.
check_metric_matches_merges
