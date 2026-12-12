#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

settings="SETTINGS max_threads = 1, query_plan_merge_filters = 1, query_plan_filter_push_down = 0,
    short_circuit_function_evaluation = 'disable'"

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
prefix=$(seq 11 34 | sed 's/.*/number % & AND /' | tr -d '\n')
query="SELECT number FROM numbers(10) WHERE ${prefix}number % 3 = 0 ORDER BY number $settings"
filter_count "$query"
$CLICKHOUSE_CLIENT --query "$query"

# The first eight filters admit zero. The ninth must discard it before `intDiv` runs.
prefix=$(seq 11 18 | sed 's/.*/number % & < 2 AND /' | tr -d '\n')
query="SELECT number FROM numbers(2) WHERE ${prefix}number % 2 AND intDiv(10, number) $settings"
filter_count "$query"
$CLICKHOUSE_CLIENT --query "$query"
