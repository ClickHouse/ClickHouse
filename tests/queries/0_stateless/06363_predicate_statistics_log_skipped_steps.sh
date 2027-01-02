#!/usr/bin/env bash
#
# `system.predicate_statistics_log` gets one filter row per PREWHERE read step, and only for a step
# that read rows itself: a step whose predecessor emptied every granule is left out, and the step that
# reads the virtual column of a text index is not a filter step at all. The whole-predicate columns of
# the rows that are written still describe the complete PREWHERE.
# Behaviour source: docs/reference/system-tables/predicate_statistics_log.mdx ("Row shapes") and
# `predicate_statistics_sample_rate` in src/Core/Settings.cpp.
#
# The log is a server-wide table that keeps the rows of earlier runs, so every assertion below is
# scoped to this invocation: the tables carry the test database, and the rows are matched through
# `initial_query_id` so that reads executed as remote sub-queries (parallel replicas) are included.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

RUN_ID="${CLICKHOUSE_DATABASE}_$(${CLICKHOUSE_CLIENT} -q "SELECT lower(hex(generateUUIDv4()))")"
T_SKIP="t_pred_skip_${RUN_ID}"
T_INDEX="t_pred_index_${RUN_ID}"
START=$(${CLICKHOUSE_CLIENT} -q "SELECT now()")

# Under parallel replicas the reads run as remote sub-queries, so the log rows are keyed by the
# sub-query `query_id` rather than by the client one. Match them all through `initial_query_id`.
# `current_database` is only set on the initiator row, so the sub-query rows are let through by
# `query_id != initial_query_id` instead.
qids() { echo "query_id IN (SELECT query_id FROM system.query_log WHERE initial_query_id = '$1' AND (current_database = currentDatabase() OR query_id != initial_query_id) AND event_date >= yesterday() AND event_time >= '$START' AND type = 'QueryFinish')"; }

PRED_SETTINGS="predicate_statistics_sample_rate = 1, enable_multiple_prewhere_read_steps = 1,
    query_plan_merge_filters = 0, use_query_condition_cache = 0, optimize_move_to_prewhere = 1,
    allow_reorder_prewhere_conditions = 0, enable_full_text_index = 1, use_skip_indexes = 1,
    use_skip_indexes_on_data_read = 1, query_plan_direct_read_from_text_index = 1,
    query_plan_optimize_count_from_text_index = 0"

${CLICKHOUSE_CLIENT} --enable_full_text_index 1 -q "
CREATE TABLE ${T_SKIP} (id UInt64, status String, category String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0;

INSERT INTO ${T_SKIP} SELECT number, 'active', 'cat_a' FROM numbers(20000);

CREATE TABLE ${T_INDEX} (id UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha))
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, min_bytes_for_wide_part = 0;

INSERT INTO ${T_INDEX} SELECT number, if(number % 100 = 0, 'needle here', 'haystack only') FROM numbers(20000);
"

# Two read steps, one per column. Both conditions reject every row, so the first step empties every
# granule and the second one never gets a row to read.
${CLICKHOUSE_CLIENT} --query_id "skip_${RUN_ID}" -q \
    "SELECT count() FROM ${T_SKIP} PREWHERE status = 'nope' AND category = 'nocat' SETTINGS ${PRED_SETTINGS}"

# Three read steps: the filter on `id`, the virtual column of the text index, and the filter that uses it.
${CLICKHOUSE_CLIENT} --query_id "index_${RUN_ID}" -q \
    "SELECT count() FROM ${T_INDEX} PREWHERE id % 2 = 0 AND hasToken(s, 'needle') SETTINGS ${PRED_SETTINGS}"

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS predicate_statistics_log, query_log"

# Only the step that read `status` or `category` is recorded; it passed no row, and so did the PREWHERE.
echo 'skipped step'
${CLICKHOUSE_CLIENT} -q "
SELECT
    uniqExact(predicate_expression) AS steps_recorded,
    max(input_rows) > 0 AS step_read_rows,
    max(passed_rows) AS step_passed_rows,
    max(total_passed_rows) AS prewhere_passed_rows
FROM system.predicate_statistics_log
WHERE table = '${T_SKIP}' AND $(qids "skip_${RUN_ID}")
  AND predicate_expression != ''"

# The text index step does not stop the filter step from being recorded, and the rows that the whole
# PREWHERE passed add up to the rows the query returned.
echo 'index read step'
${CLICKHOUSE_CLIENT} -q "
SELECT
    count() > 0 AS steps_recorded,
    countIf(passed_rows > input_rows) AS step_passed_over_input,
    countIf(total_passed_rows > total_input_rows) AS prewhere_passed_over_input,
    sum(total_passed_rows) AS prewhere_passed_rows
FROM system.predicate_statistics_log
WHERE table = '${T_INDEX}' AND $(qids "index_${RUN_ID}")
  AND predicate_expression != ''"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE ${T_SKIP};
DROP TABLE ${T_INDEX};
"
