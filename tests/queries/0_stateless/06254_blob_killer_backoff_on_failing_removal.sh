#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
# Tag no-fasttest: creates a custom object-storage disk
# Tag no-replicated-database: every replica would create the disk over the same absolute path, so the blobs found under the root would belong to either replica
# Tag no-shared-merge-tree: SharedMergeTree does not write the blobs of the table to the disk of the `disk` setting
# Tag no-parallel: the delay between the rounds is measured, a loaded server would make it unreliable

# When the object storage rejects the removal of the only blob that is left, every round of the background removal
# finds that blob and removes nothing. The rounds must then back off exponentially instead of retrying at the fixed
# `interval_sec`.
#
# The removal of one blob is made to fail for good, as in 06000_local_object_storage_delete_error_blob_storage_log.sh:
# the blob is replaced by a directory, which `unlink` can never remove. The other blobs of the table are removed by the
# first round, so that round makes progress and the next one comes after `interval_sec` (1 second). From then on every
# round fails, and the delay between two failed attempts at the planted blob doubles: about 1, 2, 4 seconds.
# Without the backoff all of them would be about 1 second apart (`interval_sec` with a jitter of +-0.5 second).
# `SYSTEM WAIT BLOBS CLEANUP` is not used while measuring, because it starts rounds of its own.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Every blob under the root must belong to this test's tables, so the fuzzer must not copy them as `__fuzz_N` tables;
# and a table that the stress test leaves behind must not be loaded after a restart, so they live in a Memory database.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE_1}; CREATE DATABASE ${CLICKHOUSE_DATABASE_1} ENGINE = Memory" || exit 1
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$CLICKHOUSE_DATABASE_1}

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
# The `_blobs` suffix keeps the root of the object storage apart from the `local` metadata of the disk, see 06000.
disk_root="${CLICKHOUSE_DISKS_FILES%/}/${disk_name}_blobs"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS disk = disk(
        name = '${disk_name}',
        type = 'local_blob_storage',
        path = '${disk_root}/');
    INSERT INTO t VALUES (1);
    SELECT count() FROM t;
"

victim=$(find "${disk_root}" -type f | sort | head -1)
rm "${victim}"
mkdir "${victim}"

${CLICKHOUSE_CLIENT} --enable_blob_storage_log 1 -q "DROP TABLE t SYNC"

# Wait until the removal of the planted blob has failed 4 times. The retries are not instant, so this is polled, not slept for.
attempts=0
for _ in {1..120}
do
    attempts=$(${CLICKHOUSE_CLIENT} -q "
        SYSTEM FLUSH LOGS blob_storage_log;
        SELECT count() FROM system.blob_storage_log
        WHERE event_type = 'Delete' AND error_code != 0 AND remote_path = '${victim}' AND event_date >= yesterday()
        SETTINGS max_rows_to_read = 0;")
    [ "${attempts}" -ge 4 ] && break
    sleep 1
done

# A line of its own, so that a run that never reached 4 failed attempts is told apart from one whose pauses did not grow.
[ "${attempts}" -ge 4 ] || echo "the removal failed only ${attempts} times"

# The largest pause between two failed attempts is at least 2.5 seconds, which a fixed pause of about 1 second cannot give.
${CLICKHOUSE_CLIENT} -q "
    SELECT 'the retries of the failed removal back off', arrayMax(arrayDifference(arraySort(groupArray(toFloat64(event_time_microseconds))))) >= 2.5
    FROM system.blob_storage_log
    WHERE event_type = 'Delete' AND error_code != 0 AND remote_path = '${victim}' AND event_date >= yesterday()
    SETTINGS max_rows_to_read = 0;
"

# Nothing is asserted from here on: let the directory go again and wait for the retried removal, so that the
# disk is left empty and the background removal has nothing left to retry.
rmdir "${victim}"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT BLOBS CLEANUP '${disk_name}'"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${CLICKHOUSE_DATABASE_1} SYNC"
