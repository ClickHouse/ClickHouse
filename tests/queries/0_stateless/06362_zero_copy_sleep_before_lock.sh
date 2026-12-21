#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag zookeeper: ReplicatedMergeTree and the zero-copy lock keep their state in ZooKeeper
# Tag no-fasttest: needs the `s3_no_cache` storage policy, which the fasttest does not configure
# Tag no-replicated-database: the Replicated database engine rewrites the explicit ZooKeeper path
# Tag no-shared-merge-tree: the settings under test belong to zero-copy replication of ReplicatedMergeTree

# With zero-copy replication only one replica executes a merge, so before it takes the exclusive lock it
# sleeps a random time to spread the merges over the replicas (maybeSleepBeforeZeroCopyLock in
# src/Storages/MergeTree/ReplicatedMergeMutateTaskBase.cpp). The two settings pinned below hold the
# threshold on the estimated size of the result part; their descriptions in MergeTreeSettings.cpp say that
# above the no-scale one the merge sleeps up to 500 ms and above the other one it sleeps scaled with
# log(size). Both only delay its start, so the merge must still run and keep every row in each of the
# three states. Which decision the merge took is announced once per merge in the server log, and the test
# reads it back from system.text_log: did a merge of this table wait before the lock, and with which border.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

T="t_zero_copy_sleep_before_lock"

# The task that executes a merge entry logs under "<short name of the table>::<result part>
# (MergeFromLogEntryTask)" (MergeFromLogEntryTask.cpp), and that short name is the uuid of the table, or
# "<database>.<table>" when the database engine gives its tables no uuid (StorageID::getShortName, e.g. in an
# Ordinary database). A result part starts with its partition id, so the prefix below keeps every count of
# this test independent of every other table, of the other cases and of parallel runs of the test.
P=$($CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS $T SYNC;
    CREATE TABLE $T (p UInt8, k UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/$T', '1')
    PARTITION BY p ORDER BY k
    SETTINGS storage_policy = 's3_no_cache',
             allow_remote_fs_zero_copy_replication = 1,
             zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock = 1099511627776,
             zero_copy_merge_mutation_min_parts_size_sleep_before_lock = 0,
             old_parts_lifetime = 3600, cleanup_delay_period = 3600,
             max_cleanup_delay_period = 3600, cleanup_delay_period_random_add = 0;
    SELECT if(uuid = toUUID('00000000-0000-0000-0000-000000000000'), currentDatabase() || '.$T', toString(uuid))
    FROM system.tables WHERE database = currentDatabase() AND name = '$T'")

W="event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
   AND message_format_string LIKE '%intentionally sleep%' AND startsWith(logger_name,"
# The announcement reaches system.text_log through two queues that drop rows while they are full: the async
# log queue (AsyncLoggingTextLogDroppedMessages, src/Loggers/OwnSplitChannel.cpp) and the queue of the system
# log itself (system_log_dropped_rows_total, src/Common/SystemLogBase.cpp). Both count for the whole server,
# so if either moved while a merge ran, a missing announcement of that merge proves nothing: it is repeated.
E="SELECT (SELECT sum(value) FROM system.events WHERE event = 'AsyncLoggingTextLogDroppedMessages')
         + (SELECT toUInt64(sum(value)) FROM system.dimensional_metrics
            WHERE metric = 'system_log_dropped_rows_total' AND labels['table'] = 'text_log')"

# Three lines about the merge of partition $1: did it announce anything, the drop counter now, and the three
# yes/no answers of case $2 - did a merge wait before the lock, with the fixed border, with the scaled one.
# Rows are counted; no size and no duration is read out of them.
answers() {
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log WHERE $W '$P::$1_');
        $E;
        SELECT 'decision of case $2',
               countIf(message LIKE 'Size of merge is %intentionally sleep%') > 0,
               countIf(message LIKE '% for no scale)%') > 0,
               countIf(message LIKE '% for log scale)%') > 0
        FROM system.text_log WHERE $W '$P::$1_')"
}

# One case: run the statements $3 that set it up, merge two fresh parts of one partition, assert the rows of
# that first merge, then answer which decision the merge took. While nothing was announced and a log row was
# lost during the merge, it is repeated in a new partition; after ten such merges, or past the test deadline
# (clickhouse_test_time_left of shell_config.sh), the case reports no decision and so fails.
run_case() {
    local c=$1 part=$1 pre=$3 a=0 ok=0 out d
    while clickhouse_test_time_left; do
        out=$($CLICKHOUSE_CLIENT -q "$pre
            $E;
            INSERT INTO $T SELECT $part, number FROM numbers(50);
            INSERT INTO $T SELECT $part, number + 50 FROM numbers(50);
            OPTIMIZE TABLE $T PARTITION $part FINAL SETTINGS alter_sync = 2;
            SYSTEM SYNC REPLICA $T;
            SELECT '$2', count(), uniqExact(_part) FROM $T WHERE p = $c")
        d=$(echo "$out" | sed -n 1p)
        [ "$a" = 0 ] && echo "$out" | sed -n 2p
        out=$(answers "$part" "$c")
        if [ "$(echo "$out" | sed -n 1p)" = 1 ] || [ "$(echo "$out" | sed -n 2p)" = "$d" ]; then ok=1; break; fi
        a=$((a + 1)); pre=""
        [ "$a" = 10 ] && break
        part=$((c * 10 + a))
    done
    [ "$ok" = 1 ] || { echo "case $c: no merge was observed in a window in which no log row was lost"; return; }
    echo "$out" | sed -n 3p
}

# Case 1: the no-scale threshold is 1 TiB and the log scale is off, so the merge does not wait at all.
run_case 1 'threshold above the part size' ""

# Case 2: the no-scale threshold is one byte, so every merge waits, with the fixed 500 ms border.
run_case 2 'no scale threshold below the part size' \
    "ALTER TABLE $T MODIFY SETTING zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock = 1;"

# Case 3: the log scale threshold is the size of two such parts, measured on a probe partition while merges
# are stopped. A merge estimates 1.1 times that size, so it lands just above the threshold and the border
# of its random wait stays close to 500 ms.
L=$($CLICKHOUSE_CLIENT -q "
    SYSTEM STOP MERGES $T;
    INSERT INTO $T SELECT 9, number FROM numbers(50);
    INSERT INTO $T SELECT 9, number + 50 FROM numbers(50);
    SELECT sum(bytes) FROM system.parts
    WHERE active AND database = currentDatabase() AND table = '$T' AND partition = '9'")
run_case 3 'log scale threshold below the part size' \
    "ALTER TABLE $T DROP PARTITION 9;
     ALTER TABLE $T MODIFY SETTING
         zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock = 0,
         zero_copy_merge_mutation_min_parts_size_sleep_before_lock = $L;
     SYSTEM START MERGES $T;"

$CLICKHOUSE_CLIENT -q "
    SELECT 'all cases', count(), uniqExact(p), sum(k) FROM $T WHERE p IN (1, 2, 3);
    DROP TABLE $T SYNC;
"
