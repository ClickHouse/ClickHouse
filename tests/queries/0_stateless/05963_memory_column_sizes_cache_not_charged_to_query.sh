#!/usr/bin/env bash
# The cached column sizes of a Memory table belong to the server, not to the query that fills the cache: a read that
# fills it must not need more memory than a read that finds it filled.
#
# The peaks are compared with the peak of a read of a twin table whose cache is already filled, so that the test does
# not depend on the build. A read that also paid for the cache would need about a third more. Each case takes the
# lowest of three peaks: a query is sometimes charged for memory that is not its own, such as the first use of a
# new thread.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --max_query_size 2097152"
columns=$(${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(arrayMap(i -> concat('c', leftPad(toString(i), 4, '0'), '_', repeat('x', 248), ' UInt8'), range(1024)), ', ')")
zeros=$(${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(arrayMap(i -> '0', range(1024)), ', ')")
tables="t_sizes_warm t_sizes_cold_1 t_sizes_cold_2 t_sizes_cold_3"

for table in ${tables}
do
    ${CLIENT} -q "DROP TABLE IF EXISTS ${table}"
    # Through the standard input: the statement is longer than a command line argument may be.
    echo "CREATE TABLE ${table} (${columns}) ENGINE = Memory" | ${CLIENT}
    ${CLIENT} -q "INSERT INTO ${table} VALUES (${zeros})"
done

# The peak memory of a read of the column sizes of the table, or a huge number if the read failed.
function peak()
{
    local value
    value=$(${CLIENT} --max_untracked_memory 1 --max_threads 1 --print-profile-events --profile-events-delay-ms=-1 \
        -q "SELECT sum(data_compressed_bytes) FROM system.columns WHERE database = currentDatabase() AND table = '$1' FORMAT Null" 2>&1 \
        | grep -o "MemoryTrackerPeakUsage: [0-9]*" | grep -o "[0-9]*$" | tail -1)
    echo "${value:-999999999999}"
}

function lowest()
{
    printf '%s\n' "$@" | sort -n | head -1
}

peak t_sizes_warm > /dev/null
limit=$(lowest "$(peak t_sizes_warm)" "$(peak t_sizes_warm)" "$(peak t_sizes_warm)")
limit=$((limit + limit / 5))

# Each read fills the cache of its table.
filling=$(lowest "$(peak t_sizes_cold_1)" "$(peak t_sizes_cold_2)" "$(peak t_sizes_cold_3)")
echo "filling the cache: $((filling <= limit))"

# Each read replaces the cache of the previous state of the data.
replacing=999999999999
for table in t_sizes_cold_1 t_sizes_cold_2 t_sizes_cold_3
do
    ${CLIENT} -q "INSERT INTO ${table} VALUES (${zeros})"
    replacing=$(lowest "${replacing}" "$(peak "${table}")")
done
echo "replacing the cache: $((replacing <= limit))"

for table in ${tables}
do
    ${CLIENT} -q "DROP TABLE ${table}"
done
