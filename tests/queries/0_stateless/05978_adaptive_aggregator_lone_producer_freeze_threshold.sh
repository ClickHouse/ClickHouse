#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A single-stream aggregation whose previous adaptive run had at least `adaptive_aggregator_freeze_threshold` (T)
# keys but fewer than 2T freezes at 2T, by the hash-table statistics, unless a table of all those keys would take
# more memory than the byte bound or the external-aggregation threshold. The previous run's keys are its table's keys
# plus its staged records, so a run whose keys repeat after the freeze counts them more than once. Each run prints
# whether it froze, whether a run that did not freeze took the merge by cell index, and whether it staged as many
# records as the run before it of the same cell; the `keys grew` cell also prints its staged records, which pin the
# raised threshold at 2T. The counters are the change of `system.events` over a run, so all cells run in one
# clickhouse-local process, which also has hash-table statistics of its own.

settings="max_block_size = 8192, max_threads_min_free_memory_per_thread = 0, compile_aggregate_expressions = 0,
    optimize_aggregation_in_order = 0, collect_hash_table_stats_during_aggregation = 1,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 50000000,
    max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    adaptive_aggregator_freeze_threshold = 16384, adaptive_aggregator_freeze_threshold_bytes = 4194304,
    enable_adaptive_aggregator = 1, max_threads = 1, adaptive_aggregator_disable_thaw = 0"

# Prints the two queries of a run: the aggregation, and the counters so far.
function run()
{
    local cell=$1 label=$2 query=$3 extra=${4:-}
    echo "SELECT '$cell', '$label', count(), sum(c) FROM ($query) ${extra:+SETTINGS $extra};"
    echo "SELECT sumIf(value, event = 'AdaptiveAggregationLocalFreezes'), sumIf(value, event = 'AdaptiveAggregationStagedRecords'),
        sumIf(value, event = 'AggregationPartitionsMergedByCellIndex') FROM system.events;"
}

function runs()
{
    local cell=$1 query=$2 extra=${3:-}
    for label in 1 2 3; do
        run "$cell" "$label" "$query" "$extra"
    done
}

function queries()
{
    echo "SET $settings;"

    runs '27k unique keys' 'SELECT toUInt64(number) AS k, count() AS c FROM numbers(27000) GROUP BY k'
    # The first 270000 rows repeat 1000 keys, so the table freezes above T, between blocks, and the rest is staged.
    runs 'frozen above T, many staged' \
        'SELECT toUInt64(if(number < 270000, number % 1000, number)) AS k, count() AS c FROM numbers(400000) GROUP BY k'
    runs '27k keys staged twice' \
        'SELECT toUInt64(number % 27000) AS k, sum(toNullable(toDecimal64(number, 2))) AS c FROM numbers(54000) GROUP BY k'

    local mt='SELECT k, count() AS c FROM t GROUP BY k'
    echo "CREATE TABLE v (k UInt64) ENGINE = MergeTree ORDER BY tuple();"
    echo "INSERT INTO v SELECT number FROM numbers(1000);"
    run 'few keys, then many' a "${mt/FROM t/FROM v}"
    echo "INSERT INTO v SELECT number FROM numbers(1000, 100000);"
    run 'few keys, then many' b "${mt/FROM t/FROM v}"
    run 'few keys, then many' c "${mt/FROM t/FROM v}"

    # Without the byte bound, which would freeze the grown table when its buffer reaches 4 MiB past 2T keys.
    local nb='adaptive_aggregator_freeze_threshold_bytes = 0'
    echo "CREATE TABLE t (k UInt64) ENGINE = MergeTree ORDER BY tuple();"
    echo "INSERT INTO t SELECT number FROM numbers(27000);"
    run 'keys grew' a "$mt" "$nb"
    run 'keys grew' b "$mt" "$nb"
    echo "INSERT INTO t SELECT number FROM numbers(27000, 200000);"
    run 'keys grew' c "$mt" "$nb"
    run 'keys grew' d "$mt" "$nb"

    echo "CREATE TABLE u (k UInt64) ENGINE = MergeTree ORDER BY tuple();"
    echo "INSERT INTO u SELECT number FROM numbers(40000);"
    run 'keys shrank' a "${mt/FROM t/FROM u}"
    echo "TRUNCATE TABLE u;"
    echo "INSERT INTO u SELECT number FROM numbers(27000);"
    run 'keys shrank' b "${mt/FROM t/FROM u}"
    run 'keys shrank' c "${mt/FROM t/FROM u}"

    runs 'exactly T keys' 'SELECT toUInt64(number) AS k, count() AS c FROM numbers(16384) GROUP BY k'
    runs 'exactly 2T keys' 'SELECT toUInt64(number) AS k, count() AS c FROM numbers(32768) GROUP BY k'
    runs 'no parallel single-level merge' 'SELECT toUInt64(number) AS k, count() AS c FROM numbers(27003) GROUP BY k' \
        'enable_parallel_single_level_merge = 0'
    runs 'no merge by index' 'SELECT toUInt64(number) AS k, count() AS c FROM numbers(27004) GROUP BY k' \
        'enable_parallel_single_level_merge_by_index = 0'

    # The `uniqExact` states of 28000 keys take about 9 MB, over the byte bound of 4 MiB.
    runs 'heavy states' 'SELECT toUInt64(number) AS k, uniqExact(number) AS c FROM numbers(28000) GROUP BY k'
    # A table of 28001 keys takes 1 MiB, over the external-aggregation threshold of runs b and c.
    local q='SELECT toUInt64(number) AS k, count() AS c FROM numbers(28001) GROUP BY k'
    run 'over the external-aggregation threshold' a "$q"
    run 'over the external-aggregation threshold' b "$q" 'max_bytes_before_external_group_by = 1000000'
    run 'over the external-aggregation threshold' c "$q" 'max_bytes_before_external_group_by = 1000000'
    # 40000 keys outgrow the 65536 cells that hold T = 30000 keys at half load, and the next buffer takes 4 MiB.
    runs 'threshold of 30000' 'SELECT toUInt64(number) AS k, count() AS c FROM numbers(40000) GROUP BY k' \
        'adaptive_aggregator_freeze_threshold = 30000'
    # 16384 short keys, then 11616 long ones: a table of all of them takes 5.5 MB, which only the staged records show.
    runs 'long staged keys' \
        'SELECT [if(number < 16384, toString(number), repeat(toString(number), 20))] AS k, count() AS c FROM numbers(28000) GROUP BY k' \
        'adaptive_aggregator_freeze_threshold_bytes = 5242880'
}

$CLICKHOUSE_LOCAL --query "$(queries)" | awk -F'\t' '
    NR % 2 == 1 { cell = $1; result = $0; next }
    {
        staged = $2 - staged_total;
        by_index = $3 - by_index_total;
        line = result "\t" (($1 > freezes) ? "froze" : (by_index > 0 ? "did not freeze, merged by cell index" : "did not freeze, not merged by cell index"));
        if (cell == previous_cell)
            line = line "\t" (staged == previous_staged ? "staged as the run before" : (staged < previous_staged ? "staged less" : "staged more"));
        if (cell == "keys grew")
            line = line "\tstaged " staged;
        print line;
        freezes = $1; staged_total = $2; by_index_total = $3; previous_staged = staged; previous_cell = cell;
    }'
