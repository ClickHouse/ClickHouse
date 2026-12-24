#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

settings="SETTINGS max_threads = 1, query_plan_merge_filters = 1, query_plan_filter_push_down = 0,
    short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 0"

filter_count()
{
    # Text EXPLAIN can print consecutive filters as `FilterTransform × N`.
    $CLICKHOUSE_CLIENT --query "
        SELECT sum(ifNull(toUInt64OrNull(extract(explain, '× ([0-9]+)')), 1))
        FROM (EXPLAIN PIPELINE $1)
        WHERE explain LIKE '%FilterTransform%'"
}

filter_count "SELECT number FROM numbers(10) WHERE number % 2 AND number % 3 AND number % 5 AND number % 7 $settings"

# The prefix admits 1 through 9. Only the last predicate selects 3, 6 and 9.
# Eight filters with one condition each, one filter with the next sixteen, and the final filter with the last one.
prefix=$(seq 11 34 | sed 's/.*/number % & AND /' | tr -d '\n')
query="SELECT number FROM numbers(10) WHERE ${prefix}number % 3 = 0 ORDER BY number $settings"
filter_count "$query"
$CLICKHOUSE_CLIENT --query "$query"

# `number % 20` is also an argument of `sum`, so the filter computes it for every row it receives, before any condition
# of the same filter rejects the row. It ends the group before it, and it is not combined into the final filter.
# Eight filters with one condition each, one with `number % 19`, one with the next fifteen, and the final filter.
prefix=$(seq 11 18 | sed 's/.*/number % & AND /' | tr -d '\n')
rest=$(seq 19 35 | sed 's/.*/number % & AND /' | tr -d '\n')
query="SELECT sum(number % 20) FROM numbers(10) WHERE ${prefix}${rest% AND } $settings"
filter_count "$query"
$CLICKHOUSE_CLIENT --query "$query"

# `intHash32(number)` is computed by the tenth condition and by the last one, outside the group. If the group
# included the tenth condition, it would compute `intHash32(number)` for every row it receives. So the ninth condition
# gets a filter of its own, the next sixteen are grouped, and the last one is in the final filter.
prefix=$(seq 11 18 | sed 's/.*/number % & AND /' | tr -d '\n')
rest=$(seq 20 34 | sed 's/.*/number % & AND /' | tr -d '\n')
query="SELECT number FROM numbers(10) WHERE ${prefix}number % 19 AND intHash32(number) % 5 AND ${rest}(intHash32(number) % 7 + number % 3) = 0 ORDER BY number $settings"
filter_count "$query"
$CLICKHOUSE_CLIENT --query "$query"

# The first eight filters admit zero. The ninth must discard it before `intDiv` runs.
prefix=$(seq 11 18 | sed 's/.*/number % & < 2 AND /' | tr -d '\n')
query="SELECT number FROM numbers(2) WHERE ${prefix}number % 2 AND intDiv(10, number) $settings"
filter_count "$query"
$CLICKHOUSE_CLIENT --query "$query"

# Without short-circuit evaluation, a group would evaluate all its conditions on every row it receives,
# so every condition gets a filter of its own.
prefix=$(seq 11 34 | sed 's/.*/number % & AND /' | tr -d '\n')
filter_count "SELECT number FROM numbers(10) WHERE ${prefix}number % 3 = 0 SETTINGS max_threads = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 0, short_circuit_function_evaluation = 'disable'"

# The ninth condition rejects every row. The multiplications after it must not be evaluated together on the whole block,
# because their results would exceed the memory limit.
atoms=$(seq 0 7 | sed 's/.*/number % (1000003 + &) < 1000000 AND /' | tr -d '\n')
products=$(seq 2 129 | sed 's/.*/ AND number * &/' | tr -d '\n')
$CLICKHOUSE_CLIENT --query "
    SELECT count() FROM numbers(1000000) WHERE ${atoms}number % 2 > 1${products}
    SETTINGS max_threads = 1, max_block_size = 65536, query_plan_filter_push_down = 0, query_plan_merge_filters = 1,
        compile_expressions = 0, max_memory_usage = 50000000"

# With reordering, the cheap last condition is split before the sixteen heavy `like` after the first eight,
# so the heavy conditions run only on the rows it selects. Print the position of its filter.
atoms=$(seq 11 18 | sed 's/.*/number % & < 20 AND /' | tr -d '\n')
likes=$(seq 0 15 | sed "s/.*/s LIKE '%&%' AND /" | tr -d '\n')
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_and_split (number UInt64, s String) ENGINE = Memory;
    SELECT number FROM (
        SELECT rowNumberInAllBlocks() + 1 AS number, explain FROM (
            EXPLAIN actions = 1, compact = 1, pretty = 0
            SELECT number FROM t_and_split WHERE ${atoms}${likes}number % 3 = 0
            SETTINGS query_plan_merge_filters = 1, query_plan_filter_push_down = 0, optimize_move_to_prewhere = 0,
                short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 1)
        WHERE explain LIKE '%AND column%')
    WHERE explain LIKE '%equals(modulo(%'
    -- EXPLAIN describes the split with the settings of the outer query.
    SETTINGS short_circuit_function_evaluation = 'enable', short_circuit_function_evaluation_reorder_arguments = 1;
    DROP TABLE t_and_split;"

# The ninth condition rejects every row. Eager map lookups and comparisons in the same filter would
# still scan every row. Each lookup needs its own filter (8 + 1 + 8).
atoms=$(seq 0 7 | sed 's/.*/number % (1000003 + &) < 1000000 AND /' | tr -d '\n')
prefix="SELECT count() FROM values('number UInt64, m Map(String, UInt64), s String, a Array(UInt64)',
    (0, map('k', 1), '', [0])) WHERE ${atoms}number % 2 > 1"
settings="$settings, optimize_move_to_prewhere = 0"

lookups=$(seq 0 7 | sed "s/.*/ AND m['absent&'] > 0/" | tr -d '\n')
filter_count "$prefix$lookups $settings"

# `isNotDistinctFrom` returns a non-nullable result, so the nullable predicate check alone cannot catch this lookup.
lookups=$(seq 0 7 | sed "s/.*/ AND isNotDistinctFrom(arrayElementOrNull(m, 'absent&'), toUInt64(&))/" | tr -d '\n')
filter_count "$prefix$lookups $settings"

# With forced lazy evaluation the lookups can stay in the final filter.
filter_count "$prefix$lookups ${settings/enable/force_enable}"

# Keep the string comparison out of the rejecting filter.
filter_count "$prefix AND s < 'value' $settings"

# The array comparison also prevents a group of 16. Only the last 15 numeric conditions can share a filter.
tail_atoms=$(seq 101 115 | sed 's/.*/ AND number % &/' | tr -d '\n')
filter_count "$prefix AND a = [toUInt64(0)]$tail_atoms $settings"
