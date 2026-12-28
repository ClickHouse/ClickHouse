#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Once the threads of a run of the adaptive aggregator thaw, the hash-table statistics keep the verdict, and
# the threads of the later runs of the query start thawed. They never freeze, but their tables still go to
# disk through the partitions of the adaptive merge. A thawed table turns two-level, so the write walks its
# buckets. The cells cover the tables that this walk tells apart: with and without aggregates, each with one
# iterator over a bucket (`UInt64` keys) and with several sub-tables in it (the legacy string table, and
# `UInt32` beside `String`). The verdict of a run with one thread is kept apart from that of a run with
# several, so one cell has one thread.
#
# Every cell runs its query twice and compares each result with that of the feature off. The first run has no
# external-aggregation threshold, and small blocks, so its threads thaw. The second has a threshold of one
# byte, which writes the table after every block. In the last cell it has no threshold either: the tables stay
# in memory, and because the top 10 keeps few of their groups and `min` of a string owns memory, the adaptive
# merge still runs and skips the buckets that hold no group of the top.
#
# The keys repeat in every lane of `UNION ALL`, and each lane feeds one thread. The counters of a run are the
# change of `system.events` over it, so all cells run in one clickhouse-local process, which also has
# hash-table statistics of its own.

settings="enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 256, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 1, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192,
    group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, enable_packed_string_keys_in_aggregation = 0,
    max_bytes_before_external_group_by = 0, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0"

# Prints the two runs of a cell, each followed by the counters so far.
function cell()
{
    local name=$1 threads=$2 key=$3 aggregates=$4 order=${5:-} second_run=${6:-max_bytes_before_external_group_by = 1}
    local lane="SELECT number FROM numbers(400000)"
    local source=$lane
    for ((i = 1; i < threads; ++i)); do source+=" UNION ALL $lane"; done
    local query="SELECT (count(), sum(cityHash64(tuple(*)))) FROM (SELECT $key$aggregates FROM ($source) GROUP BY $key $order)"
    local run_settings
    for run_settings in "max_block_size = 1024" "$second_run"; do
        echo "SELECT '$name', ($query SETTINGS $run_settings) = ($query SETTINGS enable_adaptive_aggregator = 0)
            SETTINGS max_threads = $threads;"
        echo "SELECT sumIf(value, event = 'AdaptiveAggregationLocalFreezes'), sumIf(value, event = 'AdaptiveAggregationThaws'),
            sumIf(value, event = 'AdaptiveAggregationTableSpills'), sumIf(value, event = 'AdaptiveAggregationPrunedUnits')
            FROM system.events;"
    done
}

function queries()
{
    local number="toUInt64(number % 2048)" string="concat('key', toString(number % 2048))"
    echo "SET $settings;"
    cell 'UInt64, sum' 2 "$number" ', sum(number)'
    cell 'UInt64, no aggregates' 2 "$number" ''
    cell 'String, count' 2 "$string" ', count()'
    cell 'UInt32 and String, no aggregates' 2 "toUInt32(number % 2), $string" ''
    cell 'one thread' 1 "$number" ', sum(number)'
    # In a lane, every odd row belongs to one of 10000 groups of 20 rows, and every even row to one of 448
    # groups, of which the largest have different sizes of up to 893 rows.
    cell 'top 10 in memory' 2 'if(number % 2 = 0, toUInt64(sqrt(intDiv(number, 2) * 7919 % 200000)), 1000 + number % 20000)' \
        ', count() AS c, min(toString(number))' 'ORDER BY c DESC LIMIT 10' 'max_bytes_before_external_group_by = 0'
}

$CLICKHOUSE_LOCAL --query "$(queries)" | awk -F'\t' '
    NR % 2 == 1 { result = $0; next }
    {
        printf "%s\t%s\t%s\t%s\n", result, ($1 > freezes ? "froze" : "did not freeze"),
            ($2 > thaws ? "thawed" : "did not thaw"), ($3 > tables ? "wrote tables" : "wrote no table") \
            (NR % 4 == 0 && $4 > pruned ? "\tpruned" : "");
        freezes = $1; thaws = $2; tables = $3; pruned = $4;
    }'
