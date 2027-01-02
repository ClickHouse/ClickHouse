#!/usr/bin/env bash
# Tags: no-object-storage, no-random-detach
# Tag no-object-storage: the read profile callback covered here is invoked by ReadBufferFromFileDescriptor,
# so the part has to be read from a local file; the object storage runs replace the default storage policy
# and read through buffers that never call it.
# Tag no-random-detach: the four slow queries read the same table at the same time, and a query does not find
#   the table while another one has it detached
#
# Coverage of MergeTreeReadPool::profileFeedback, the slow-read backoff that lowers the number of threads
# reading a MergeTree table. Expected behaviour: the descriptions of read_backoff_min_latency_ms,
# read_backoff_max_throughput, read_backoff_min_interval_between_events_ms, read_backoff_min_events and
# read_backoff_min_concurrency in src/Core/Settings.cpp. The five queries below read the same eight rows
# with the same settings and differ in exactly one of the settings under test, so each asserted row
# isolates one check of the feedback:
#   off      read_backoff_min_latency_ms = 0      - the feedback returns before it looks at the read
#   floor    read_backoff_min_concurrency = 2     - the read is slow, but the concurrency floor is reached
#   thr      read_backoff_max_throughput = 1      - the read is slow, but every throughput is at least 1
#   interval read_backoff_min_..._events_ms = 1e9 - the read is slow enough, but too soon after the
#                                                  previous event. The stopwatch that is compared against
#                                                  the interval is started when the pool is constructed,
#                                                  so what it has measured when the first slow read
#                                                  arrives is bounded by the duration of the query, far
#                                                  below the 1e9 milliseconds (11 days) pinned here.
#   backoff  the baseline                         - the event is counted and the thread count is lowered
# ReadBackoff of the baseline is exactly 1 and not a timing-dependent number: read_backoff_min_events = 1
# counts the first slow read, which lowers the two threads to read_backoff_min_concurrency = 1, and every
# later slow read of that query returns at the floor.
#
# The slow read does not depend on the speed of the device or on the scheduling of the reading thread.
# max_local_read_bandwidth = 1048576 installs a token bucket that starts full and whose tokens are capped
# at one second of bandwidth (Throttler::max_burst = max_speed * default_burst_seconds, one second), and
# it sleeps inside the same stopwatch whose value is reported to the feedback
# (ReadBufferFromFileDescriptor::readImpl). Row 0 is a string of 2097152 bytes which, with CODEC(NONE), is
# stored unchanged in a granule and a block of its own, so reading it is one read of
# max_read_buffer_size = 2097152 bytes. Tokens cannot grow beyond the burst, so that read sleeps at least
# (2097152 - 1048576 - 1048576 * d) / 1048576 seconds, that is one second minus d, where d is the pause
# between it and the previous accounted read of the same query; d is zero for the first accounted read of
# a query, because the throttler of a query is fresh and has measured no elapsed time before it.
# The read is therefore faster than the 1 ms threshold only if the reading thread was descheduled for a
# whole second between two reads of a query that this test requires to finish within ten.
# Direct io is what makes the accounting reliable: a read that the OS page cache served is not accounted
# at all (Throttler::throttleOSPageCacheRead) and would neither sleep nor consume a token.
#
# Every execution asserts its own counters: the query ids carry the database and the process id of this
# script, so a repeated run of the file cannot satisfy the assertion with the counters of an earlier run.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

QID="${CLICKHOUSE_DATABASE}x$$"

# index_granularity = 1 puts the large row of the insert into a granule of its own, and
# min_compress_block_size flushes the block at the end of that granule, so exactly one read of a query is
# large while the whole part stays small enough to be read within the time limit of the test. CODEC(NONE)
# keeps the row at its full length on disk and spares the test compressing and decompressing it.
# min_bytes_for_full_part_storage = 0 keeps the part in full storage (choosePartFormat takes packed only
# when the part is below that threshold, which the randomizer raises up to 512 MiB): a packed part is read
# through a view over one shared file, which serves the reads without direct io and without the profile
# callback that this test covers. min_rows_for_full_part_storage and min_level_for_full_part_storage are 0
# by default and not randomized, so the two other thresholds of that choice are already satisfied.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_backoff_feedback (k UInt64, s String CODEC(NONE)) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 1, index_granularity_bytes = 0, min_bytes_for_wide_part = 0,
        min_bytes_for_full_part_storage = 0;
    INSERT INTO t_backoff_feedback SELECT number, if(number = 0, randomString(2097152), 'x') FROM numbers(8)
    SETTINGS min_compress_block_size = 2097152, max_compress_block_size = 4194304;
"

# The settings that the callback and the plain read pool need, and the caches that would keep the reads
# away from the file. The injection splits the read into intersecting and non-intersecting ranges, which
# is read in order by another pool; the randomizer sets it to 0.13, so pin the default.
# max_threads_min_free_memory_per_thread = 0 disables the clamp of getEffectiveMaxThreads: with its
# default of 1 GiB, a server with less than 2 GiB of untracked memory left would lower max_threads to 1,
# and a single stream is read by MergeTreeReadPoolInOrder, whose profileFeedback does nothing.
COMMON="max_threads = 2, max_threads_min_free_memory_per_thread = 0,
    local_filesystem_read_method = 'pread', local_filesystem_read_prefetch = 0,
    max_read_buffer_size = 2097152, max_read_buffer_size_local_fs = 2097152,
    min_bytes_to_use_mmap_io = 0, use_reader_executor = 0, use_uncompressed_cache = 0,
    use_columns_cache = 0, use_page_cache_for_local_disks = 0, use_query_cache = 0,
    allow_prefetched_read_pool_for_local_filesystem = 0, enable_parallel_replicas = 0,
    merge_tree_min_rows_for_concurrent_read = 1, merge_tree_min_bytes_for_concurrent_read = 1,
    merge_tree_min_read_task_size = 1,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0,
    read_backoff_min_events = 1"

# Every query except the first one needs the slow read; the first returns before it looks at the read.
SLOW="min_bytes_to_use_direct_io = 1, max_local_read_bandwidth = 1048576, read_backoff_min_latency_ms = 1"

read_table() # $1 - the suffix of the query id, $2 - the settings under test
{
    ${CLICKHOUSE_CLIENT} --query_id "${QID}$1" -q \
        "SELECT count() FROM t_backoff_feedback WHERE NOT ignore(s) SETTINGS $COMMON, $2"
}

read_table off "min_bytes_to_use_direct_io = 0, max_local_read_bandwidth = 0,
    read_backoff_min_latency_ms = 0, read_backoff_max_throughput = 1000000000000,
    read_backoff_min_interval_between_events_ms = 0, read_backoff_min_concurrency = 1"

# The four slow queries share no state, so they run at the same time and spend their sleep once.
read_table floor "$SLOW, read_backoff_max_throughput = 1000000000000,
    read_backoff_min_interval_between_events_ms = 0, read_backoff_min_concurrency = 2" &
read_table thr "$SLOW, read_backoff_max_throughput = 1,
    read_backoff_min_interval_between_events_ms = 0, read_backoff_min_concurrency = 1" &
read_table interval "$SLOW, read_backoff_max_throughput = 1000000000000,
    read_backoff_min_interval_between_events_ms = 1000000000, read_backoff_min_concurrency = 1" &
read_table backoff "$SLOW, read_backoff_max_throughput = 1000000000000,
    read_backoff_min_interval_between_events_ms = 0, read_backoff_min_concurrency = 1" &
wait

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"

# SlowRead counts the events of the feedback, ReadBackoff the reductions of the thread count.
${CLICKHOUSE_CLIENT} -q "
    SELECT replaceOne(query_id, '$QID', ''), ProfileEvents['SlowRead'] > 0, ProfileEvents['ReadBackoff']
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish'
        AND current_database = currentDatabase() AND startsWith(query_id, '$QID')
    ORDER BY query_id"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_backoff_feedback"
