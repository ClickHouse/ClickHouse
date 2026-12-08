#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Once a frozen producer of the adaptive aggregator bypasses its probe and the tails are closed, a block of a
# key-only aggregation or of a lone `count()` by a fixed-width key is staged without the frozen kernel. Each
# shape prints whether its results equal those of the ordinary aggregation, whether the probes were bypassed
# and the tails closed, and whether blocks were staged directly (`AdaptiveAggregationDirectlyStagedBlocks`).
# A lone `count()` by one number key of 4 or 8 bytes takes the runs of equal keys at once, and other blocks
# take their rows one by one. The keys come in runs of 3 rows, so each shape both starts records and combines
# rows into them, and runs cross the 64-row windows in which the runs are found. The keys also repeat within a
# lane, so a key has records staged before and after the bypass. In the shapes of runs of 3 and of 1, runs
# alternate with distinct keys every 1000 rows, so a block of a lone `count()` switches between taking runs
# and taking rows. Four single-lane shapes also print the records staged and the rows that combined into
# them, which equal those of the frozen kernel.
#
# Everything runs in one clickhouse-local process, so the counters in `system.events` belong to these queries.
# Four UNION ALL lanes feed the four producers, one each, and every local table freezes at its first key.

LANES="SELECT number FROM (
    SELECT number FROM numbers(0, 131072) UNION ALL SELECT number FROM numbers(1000000, 131072)
    UNION ALL SELECT number FROM numbers(2000000, 131072) UNION ALL SELECT number FROM numbers(3000000, 131072))"

counters="SELECT sumIf(value, event = 'AdaptiveAggregationProbeBypasses'), sumIf(value, event = 'AdaptiveAggregationTailClosures'),
    sumIf(value, event = 'AdaptiveAggregationStagedRecords'), sumIf(value, event = 'AdaptiveAggregationCombinedRows'),
    sumIf(value, event = 'AdaptiveAggregationDirectlyStagedBlocks')
    FROM system.events"
queries=""
function add_shape()
{
    local label=$1 query=$2
    queries+="
    SELECT 'result', '${label}', count(), sum(cityHash64(*)) FROM (${query} SETTINGS enable_adaptive_aggregator = 0);
    SELECT 'result', '${label}', count(), sum(cityHash64(*)) FROM (${query} SETTINGS enable_adaptive_aggregator = 1);
    SELECT 'counters', '${label}', * FROM (${counters});"
}

n="(intDiv(number + 1, 3) % 30011)"
# The runs are found by compares of 32 bytes: 8 keys of 4 bytes, or 4 keys of 8 bytes.
add_shape "UInt32, runs of 3, count()" "SELECT toUInt32($n) AS a, count() FROM (${LANES}) GROUP BY a"
for aggregates in ", count()" ""
do
    suffix="runs of 3${aggregates:+, count()}"
    add_shape "UInt64, ${suffix}" "SELECT toUInt64($n) * 1000003 AS a ${aggregates} FROM (${LANES}) GROUP BY a"
    add_shape "UInt64 x 2, ${suffix}" "SELECT toUInt64($n) AS a, toUInt64($n) * 3 AS b ${aggregates} FROM (${LANES}) GROUP BY a, b"
done

m="(if(intDiv(number, 1000) % 2 = 0, intDiv(number + 1, 3), number) % 30011)"
add_shape "UInt64, runs of 3 and of 1, count()" "SELECT toUInt64($m) * 1000003 AS a, count() FROM (${LANES}) GROUP BY a"

# The frozen kernel stages these blocks itself.
n="(number % 100003)"
add_shape "Nullable(UInt64), count()" "SELECT if($n % 5 = 0, NULL, toUInt64($n)) AS a, count() FROM (${LANES}) GROUP BY a"
add_shape "String, count()" "SELECT toString($n) AS a, count() FROM (${LANES}) GROUP BY a"
add_shape "UInt64, sum()" "SELECT toUInt64($n) AS a, sum(number) FROM (${LANES}) GROUP BY a"

records=""
function add_records()
{
    local label=$1 query=$2
    records+="
    SELECT 'records', '${label}', * FROM (${counters});
    SELECT count(), sum(cityHash64(*)) FROM (${query} SETTINGS enable_adaptive_aggregator = 1, max_threads = 1) FORMAT Null;
    SELECT 'records', '${label}', * FROM (${counters});"
}

LANE="SELECT number FROM numbers(0, 196608)"
add_records "UInt32, runs of 3, count()" "SELECT toUInt32(intDiv(number + 1, 3) % 30011) AS a, count() FROM (${LANE}) GROUP BY a"
add_records "UInt64, runs of 3" "SELECT toUInt64(intDiv(number + 1, 3) % 30011) * 1000003 AS a FROM (${LANE}) GROUP BY a"
add_records "UInt64, runs of 3 and of 1, count()" "SELECT toUInt64($m) * 1000003 AS a, count() FROM (${LANE}) GROUP BY a"
add_records "UInt64 x 2, runs of 1, count()" "SELECT toUInt64(number % 100003) AS a, toUInt64(number % 100003) * 3 AS b, count()
    FROM (${LANE}) GROUP BY a, b"

session="
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET adaptive_aggregator_freeze_threshold = 1, adaptive_aggregator_freeze_threshold_bytes = 0;
SET adaptive_aggregator_disable_thaw = 1, collect_hash_table_stats_during_aggregation = 0;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET optimize_aggregation_in_order = 0, optimize_group_by_function_keys = 0, optimize_injective_functions_in_group_by = 0;"

$CLICKHOUSE_LOCAL --query "
${session}
${queries}
${records}
" | awk -F'\t' '
    # A shape prints its result with the adaptive aggregator off, then on, and the cumulative counters.
    $1 == "result" { result[$2, ++results[$2]] = $3 "\t" $4; next }
    $1 == "counters" {
        print $2 "\tresults match: " (result[$2, 1] == result[$2, 2]) "\tbypassed: " ($3 - bypasses > 0) "\tclosures: " ($4 - closures > 0) "\tdirect: " ($7 - directs > 0)
        bypasses = $3
        closures = $4
        directs = $7
    }
    # A records shape prints the cumulative counters before and after its query.
    $1 == "records" {
        if (++seen[$2] == 2)
            print $2 "\tstaged: " ($5 - staged) "\tcombined: " ($6 - combined)
        staged = $5
        combined = $6
    }'

# Blocks of a million rows whose runs of 1000 rows combine into 1000 records stay within 24 MiB, because the
# staging makes room for the records it stages, not for the rows of the block. Each shape runs in a process of
# its own and prints its result and whether it staged blocks directly.
for shape in "UInt64, runs of 1000, count()|SELECT intDiv(number, 1000) AS k, count() AS c FROM numbers(3000000) GROUP BY k" \
    "UInt64, runs of 1000|SELECT intDiv(number, 1000) AS k, k AS c FROM numbers(3000000) GROUP BY k"
do
    $CLICKHOUSE_LOCAL --query "
    ${session}
    SELECT '${shape%%|*}', count(), sum(c) FROM (${shape#*|}) SETTINGS max_threads = 1, max_block_size = 1000000, max_memory_usage = 25165824;
    SELECT 'direct', value > 0 FROM system.events WHERE event = 'AdaptiveAggregationDirectlyStagedBlocks';"
done
