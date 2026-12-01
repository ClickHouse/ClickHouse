#!/usr/bin/env bash
# The cached column sizes of a Memory table belong to the server, not to the query that fills the cache: a read that
# fills it must not need more memory than a read that finds it filled.
#
# The limit is taken from the peak of a read of a twin table whose cache is already filled, so that it does not depend
# on the build. A read that also paid for the cache would need about a third more.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="${CLICKHOUSE_CLIENT} --max_query_size 2097152"
columns=$(${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(arrayMap(i -> concat('c', leftPad(toString(i), 4, '0'), '_', repeat('x', 248), ' UInt8'), range(1024)), ', ')")
zeros=$(${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(arrayMap(i -> '0', range(1024)), ', ')")

for table in t_sizes_warm t_sizes_cold
do
    ${CLIENT} -q "DROP TABLE IF EXISTS ${table}"
    # Through the standard input: the statement is longer than a command line argument may be.
    echo "CREATE TABLE ${table} (${columns}) ENGINE = Memory" | ${CLIENT}
    ${CLIENT} -q "INSERT INTO ${table} VALUES (${zeros})"
done

function read_sizes()
{
    ${CLIENT} --max_untracked_memory 1 --max_threads 1 "${@:2}" \
        -q "SELECT sum(data_compressed_bytes) FROM system.columns WHERE database = currentDatabase() AND table = '$1'"
}

read_sizes t_sizes_warm > /dev/null
peak=$(read_sizes t_sizes_warm --print-profile-events --profile-events-delay-ms=-1 2>&1 | grep -o "MemoryTrackerPeakUsage: [0-9]*" | grep -o "[0-9]*$")
limit=$((peak + peak / 5))

# Fills the cache.
read_sizes t_sizes_cold --max_memory_usage "${limit}" 2>&1 | grep -o -m1 "^[0-9]*$\|MEMORY_LIMIT_EXCEEDED"

# Replaces the cache of the previous state of the data.
${CLIENT} -q "INSERT INTO t_sizes_cold VALUES (${zeros})"
read_sizes t_sizes_cold --max_memory_usage "${limit}" 2>&1 | grep -o -m1 "^[0-9]*$\|MEMORY_LIMIT_EXCEEDED"

${CLIENT} -q "DROP TABLE t_sizes_warm"
${CLIENT} -q "DROP TABLE t_sizes_cold"
