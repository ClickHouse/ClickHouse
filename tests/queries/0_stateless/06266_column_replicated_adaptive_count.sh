#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each stored key contributes two rows to a lone `count`. The adaptive producer must count newly inserted
# keys towards `max_rows_to_group_by`. Only its early check reports an estimate, before the exact table check.
errors="$CLICKHOUSE_TMP/06266_count.err"
$CLICKHOUSE_LOCAL --query "
    SELECT sum(c) FROM
    (
        SELECT k, count() AS c
        FROM (SELECT if(number % 17 = 0, NULL, toString(number)) AS k FROM numbers(2048))
        ARRAY JOIN range(2) AS r
        GROUP BY k
    )
    SETTINGS max_threads = 1, max_block_size = 8192, enable_lazy_columns_replication = 1,
        query_plan_lift_up_array_join = 0, enable_adaptive_aggregator = 1, collect_hash_table_stats_during_aggregation = 0,
        max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
        max_rows_to_group_by = 1000, group_by_overflow_mode = 'throw'
" 2>"$errors"

if ! grep -qE 'has about [0-9]+ rows, maximum: 1000' "$errors"; then
    cat "$errors" >&2
    exit 1
fi
echo 'estimated'
