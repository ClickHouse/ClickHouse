#!/usr/bin/env bash
# Tags: long

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ORDER BY count() DESC, key LIMIT n` is the deterministic form of a top-K by a count: the keys after the count order
# the groups that tie by it. The bucket top-K optimization serves it too, and then it must keep every group that ties
# with the worst selected one instead of any n best groups, because the rest of the sort keys choose among the ties:
# the per-bucket selection keeps the ties beside its heap, the adaptive merge does not use its count-first units, and it
# prunes by its count bins as before, which drop a group only when n groups have a strictly greater count.
# A bucket where a large part of the groups tie is not selected from: it converts as usual.
#
# The sources are made of plateaus of equal counts, so that the boundary of a top is inside a plateau in every bucket
# and in the whole result, and any choice among the ties other than by the next sort key is a wrong result:
#   `top`    - 5% of the keys have 3 rows (the keys from 0), 20% have 2 rows, 75% have 1 row;
#   `bottom` - 5% of the keys have 1 row (the keys from 0), 20% have 2 rows, 75% have 3 rows;
#   `unique` - every key has 1 row; `unique_large` is the same with buckets large enough for the first one that is
#              given up to decide for the rest of them.
# The descending top of `top` is inside the plateau of 5%: the selection keeps the ties. The descending top of `bottom`
# and of `unique` is inside a plateau that is most of every bucket: the selection gives the buckets up.
#
# Every cell runs the query with the optimization and without it, and compares the rows of the two results. The columns:
# the number of rows, whether the results are the same, whether the plan has the selection that keeps the ties, whether
# a conversion selected, and for the cells that ask for it whether the adaptive merge skipped staged records.
# Each cell runs in its own clickhouse-local process, so the counters in `system.events` belong to it alone.

function check()
{
    local label=$1 settings=$2 shape=$3 keys=$4 aggregates=$5 order=$6 pruned=${7:-}
    local source
    case $shape in
        top) source="SELECT multiIf(number < 60000, number % 20000, number < 220000, 20000 + (number - 60000) % 80000, number - 120000) AS k, number FROM numbers_mt(520000)" ;;
        bottom) source="SELECT multiIf(number < 10000, number % 10000, number < 90000, 10000 + (number - 10000) % 40000, 50000 + (number - 90000) % 150000) AS k, number FROM numbers_mt(540000)" ;;
        unique) source="SELECT number AS k, number FROM numbers_mt(400000)" ;;
        unique_large) source="SELECT number AS k, number FROM numbers_mt(3000000)" ;;
    esac
    local query="SELECT $keys, $aggregates FROM ($source) GROUP BY $keys ORDER BY $order"
    local pruned_column="'-'"
    if [ -n "$pruned" ]
    then
        pruned_column="(SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'AdaptiveAggregationPrunedRecords') > 0"
    fi
    $CLICKHOUSE_LOCAL --query "
    SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
    SET adaptive_aggregator_freeze_threshold = 128, group_by_two_level_threshold = 100, group_by_two_level_threshold_bytes = 0;
    SET collect_hash_table_stats_during_aggregation = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
    SET optimize_injective_functions_in_group_by = 0;
    SET query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, enable_adaptive_aggregator = 1;
    SET $settings;

    SET query_plan_aggregation_bucket_top_k = 1;
    CREATE TABLE with_selection ENGINE = Memory AS $query;
    CREATE TABLE counters ENGINE = Memory AS
        SELECT
            (SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'AggregationBucketTopKConversions') > 0 AS selected,
            toString($pruned_column) AS pruned;
    CREATE TABLE plan ENGINE = Memory AS SELECT count() AS keeps_ties FROM (EXPLAIN actions = 1 $query) WHERE explain LIKE '%Bucket top-K: % keeps ties%';

    SET query_plan_aggregation_bucket_top_k = 0;
    CREATE TABLE without_selection ENGINE = Memory AS $query;

    SELECT '$label',
        (SELECT count() FROM with_selection),
        (SELECT arraySort(groupArray(sipHash64(*))) FROM with_selection) = (SELECT arraySort(groupArray(sipHash64(*))) FROM without_selection),
        (SELECT keeps_ties FROM plan),
        (SELECT selected FROM counters),
        (SELECT pruned FROM counters);
    "
}

echo '-- The top is inside a small plateau: the selection keeps the ties'
check 'UInt64 key' 'max_threads = 4' top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10' pruned
check 'UInt64 key, the other direction of the key' 'max_threads = 4' top 'k' 'count() AS c' 'c DESC, k DESC LIMIT 10'
check 'String key' 'max_threads = 4' top 'toString(k) AS sk' 'count() AS c' 'c DESC, sk ASC LIMIT 10' pruned
check 'Two keys' 'max_threads = 4' top 'k, k % 3 AS r' 'count() AS c' 'c DESC, r DESC, k ASC LIMIT 10'
check 'LowCardinality key' 'max_threads = 4' top 'toLowCardinality(toString(k)) AS lk' 'count() AS c' 'c DESC, lk ASC LIMIT 10'
check 'Nullable key that ties and wins' 'max_threads = 4' top 'if(k = 7000, NULL, k) AS nk' 'count() AS c' 'c DESC, nk ASC NULLS FIRST LIMIT 10'
check 'Nullable key that ties and loses' 'max_threads = 4' top 'if(k = 7, NULL, k) AS nk' 'count() AS c' 'c DESC, nk ASC NULLS LAST LIMIT 10'
check 'Count of an argument' 'max_threads = 4' top 'k' 'count(number) AS c' 'c DESC, k ASC LIMIT 10'
check 'Count among other aggregates' 'max_threads = 4' top 'k' 'count() AS c, sum(number) AS s, avg(number % 7) AS a' 'c DESC, k ASC LIMIT 10'
check 'States with destructors' 'max_threads = 4' top 'k' 'count() AS c, uniqExact(number % 97) AS u' 'c DESC, k ASC LIMIT 10'
check 'The next key is an aggregate' 'max_threads = 4' top 'k' 'count() AS c, max(number) AS m' 'c DESC, m DESC LIMIT 10'
check 'Offset inside the ties' 'max_threads = 4' top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 5 OFFSET 20'
check 'A limit above the plateau' 'max_threads = 4' top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 25000'
check 'Without the adaptive aggregation' 'enable_adaptive_aggregator = 0' top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10'
check 'Without the adaptive aggregation, count among other aggregates' 'enable_adaptive_aggregator = 0' top 'toString(k) AS sk' 'count() AS c, sum(number) AS s' 'c DESC, sk ASC LIMIT 10'
check 'Spilled records' 'max_bytes_before_external_group_by = 800000' top 'k' 'count() AS c, sum(number) AS s' 'c DESC, k ASC LIMIT 10'
check 'Streams that never froze' 'max_threads = 16' top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10'
check 'Throw-mode group limit' "max_rows_to_group_by = 10000000, group_by_overflow_mode = 'throw'" top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10'

echo '-- The top is inside a plateau that is most of a bucket: the buckets convert as usual'
check 'Descending order' 'max_threads = 4' bottom 'toString(k) AS sk' 'count() AS c, sum(number) AS s' 'c DESC, sk DESC LIMIT 10'
check 'All the groups tie' 'max_threads = 4' unique 'k' 'count() AS c' 'c DESC, k DESC LIMIT 10'
check 'All the groups tie, Nullable key' 'max_threads = 4' unique 'if(k = 7, NULL, k) AS nk' 'count() AS c, sum(number) AS s' 'c DESC, nk ASC NULLS FIRST LIMIT 10'
check 'All the groups tie, without the adaptive aggregation' 'enable_adaptive_aggregator = 0' unique 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10'
check 'All the groups tie, large buckets' 'max_threads = 4' unique_large 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10'
check 'All the groups tie, large buckets, without the adaptive aggregation' 'enable_adaptive_aggregator = 0' unique_large 'k' 'count() AS c, sum(number) AS s' 'c DESC, k DESC LIMIT 10'

echo '-- The selection is not used'
# `WITH TIES` does not know the size of the output, and the other forms of the optimization (the selection by `uniqExact`,
# the selection by the result of an aggregate, the threshold merge) take any n best groups. In the ascending order
# the smallest count is usually shared by a large part of the groups, so the buckets would be given up.
check 'With ties' 'max_threads = 4' top 'k' 'count() AS c' 'c DESC, k ASC LIMIT 10 WITH TIES'
check 'Ascending order' 'max_threads = 4' bottom 'k' 'count() AS c' 'c ASC, k ASC LIMIT 10'
check 'Ascending order, count among other aggregates' 'max_threads = 4' bottom 'k' 'count() AS c, sum(number) AS s' 'c ASC, k DESC LIMIT 10'
check 'Ascending order, all the groups tie' 'max_threads = 4' unique 'k' 'count() AS c' 'c ASC, k DESC LIMIT 10'
check 'uniqExact' 'max_threads = 4' top 'k' 'uniqExact(number % 5) AS u' 'u DESC, k ASC LIMIT 10'
check 'Selection by the result' 'max_threads = 4' top 'k' 'sum(number % 3) AS s' 's DESC, k ASC LIMIT 10'
check 'Threshold merge' 'max_threads = 4' top 'k' 'max(number % 1000) AS m' 'm DESC, k ASC LIMIT 10'

echo '-- The plan'
# One sort key: the selection is as before, any n best groups.
$CLICKHOUSE_LOCAL --query "
    SET query_plan_enable_optimizations = 1, query_plan_push_down_limit = 1, query_plan_aggregation_bucket_top_k = 1;
    SELECT 'One sort key', count() FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY c DESC LIMIT 10)
    WHERE explain LIKE '%Bucket top-K: 10 descending' OR explain LIKE '%keeps ties%';
    SELECT 'Two sort keys', trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY c DESC, k LIMIT 10)
    WHERE explain LIKE '%Bucket top-K%';
    SELECT 'Two sort keys, offset', trimLeft(explain) FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY c DESC, k DESC LIMIT 10 OFFSET 5)
    WHERE explain LIKE '%Bucket top-K%';
    SELECT 'Two sort keys, ascending', count() FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY c ASC, k DESC LIMIT 10)
    WHERE explain LIKE '%Bucket top-K%';
    SELECT 'Two sort keys, JSON', count() FROM (EXPLAIN json = 1, actions = 1 SELECT number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY c DESC, k LIMIT 10)
    WHERE explain LIKE '%\"Keeps Ties\": true%';
    SELECT 'The count is not the first key', count() FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k, count() AS c FROM numbers(100000) GROUP BY k ORDER BY k, c DESC LIMIT 10)
    WHERE explain LIKE '%Bucket top-K%';
    SELECT 'uniqExact with two sort keys', count() FROM (EXPLAIN actions = 1 SELECT number % 1000 AS k, uniqExact(number) AS u FROM numbers(100000) GROUP BY k ORDER BY u DESC, k LIMIT 10)
    WHERE explain LIKE '%Bucket top-K%';
"
