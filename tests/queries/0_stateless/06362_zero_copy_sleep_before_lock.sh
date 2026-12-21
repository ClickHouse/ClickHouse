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

$CLICKHOUSE_CLIENT -q "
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
"

# The task that executes a merge entry logs under "<short name of the table>::<result part>
# (MergeFromLogEntryTask)" (MergeFromLogEntryTask.cpp), and that short name is the uuid of the table, or
# "<database>.<table>" when the database engine gives its tables no uuid (StorageID::getShortName, e.g. in
# an Ordinary database). A merge's result part starts with the id of its partition, so this prefix keeps
# the counts below independent of every other table and of parallel runs.
P=$($CLICKHOUSE_CLIENT -q "
    SELECT if(uuid = toUUID('00000000-0000-0000-0000-000000000000'), currentDatabase() || '.$T', toString(uuid))
    FROM system.tables WHERE database = currentDatabase() AND name = '$T'")

W="event_date >= yesterday() AND event_time >= now() - INTERVAL 10 MINUTE
   AND message_format_string LIKE '%intentionally sleep%' AND startsWith(logger_name,"

# The announcement travels through the asynchronous log queue, which drops messages while that queue is
# full (the AsyncLoggingTextLogDroppedMessages event of src/Loggers/OwnSplitChannel.cpp). A drop belongs to
# the whole server, so a merge whose announcement is missing while that counter moved proves nothing and is
# merged again in another partition; a missing announcement is never accepted as an answer.
drops() { $CLICKHOUSE_CLIENT -q "SELECT sum(value) FROM system.events WHERE event = 'AsyncLoggingTextLogDroppedMessages'"; }
announced() { $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS text_log; SELECT count() > 0 FROM system.text_log WHERE $W '$P::$1_')"; }

# Three yes/no answers per case: did a merge wait before the lock, with the fixed border, with the scaled
# one. Rows are counted; no size and no duration is read out of them.
decision() {
    $CLICKHOUSE_CLIENT -q "
        SELECT 'decision of case $2',
               countIf(message LIKE 'Size of merge is %intentionally sleep%') > 0,
               countIf(message LIKE '% for no scale)%') > 0,
               countIf(message LIKE '% for log scale)%') > 0
        FROM system.text_log WHERE $W '$P::$1_')"
}

# One case: merge two fresh parts of one partition, assert the rows of that first merge, then answer which
# decision the merge took. While nothing was announced and the server dropped log messages during the
# merge, the merge is repeated in a new partition, at most ten times.
run_case() {
    local c=$1 part=$1 a=0 d
    while true; do
        d=$(drops)
        $CLICKHOUSE_CLIENT -q "
            INSERT INTO $T SELECT $part, number FROM numbers(50);
            INSERT INTO $T SELECT $part, number + 50 FROM numbers(50);
            OPTIMIZE TABLE $T PARTITION $part FINAL SETTINGS alter_sync = 2;
            SYSTEM SYNC REPLICA $T;"
        if [ "$a" = 0 ]; then
            $CLICKHOUSE_CLIENT -q "SELECT '$2', count(), uniqExact(_part) FROM $T WHERE p = $c"
        fi
        [ "$(announced "$part")" = 1 ] && break
        [ "$(drops)" = "$d" ] && break
        a=$((a + 1))
        [ "$a" = 10 ] && break
        part=$((c * 10 + a))
    done
    decision "$part" "$c"
}

# Case 1: the no-scale threshold is 1 TiB and the log scale is off, so the merge does not wait at all.
run_case 1 'threshold above the part size'

# Case 2: the no-scale threshold is one byte, so every merge waits, with the fixed 500 ms border.
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE $T MODIFY SETTING zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock = 1;"
run_case 2 'no scale threshold below the part size'

# Case 3: the log scale threshold is the size of two such parts, measured on a probe partition while merges
# are stopped. A merge estimates 1.1 times that size, so it lands just above the threshold and the border
# of its random wait stays close to 500 ms.
$CLICKHOUSE_CLIENT -q "
    SYSTEM STOP MERGES $T;
    INSERT INTO $T SELECT 9, number FROM numbers(50);
    INSERT INTO $T SELECT 9, number + 50 FROM numbers(50);"
L=$($CLICKHOUSE_CLIENT -q "
    SELECT sum(bytes) FROM system.parts
    WHERE active AND database = currentDatabase() AND table = '$T' AND partition = '9'")
$CLICKHOUSE_CLIENT -q "
    ALTER TABLE $T DROP PARTITION 9;
    ALTER TABLE $T MODIFY SETTING
        zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock = 0,
        zero_copy_merge_mutation_min_parts_size_sleep_before_lock = $L;
    SYSTEM START MERGES $T;"
run_case 3 'log scale threshold below the part size'

$CLICKHOUSE_CLIENT -q "
    SELECT 'all cases', count(), uniqExact(p), sum(k) FROM $T WHERE p IN (1, 2, 3);
    DROP TABLE $T SYNC;
"
