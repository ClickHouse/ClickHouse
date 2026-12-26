#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: enables global failpoints

# The entries of the files of a part of a table with a UUID keep the part, so that its files are not removed before
# they are written. They share one reference to it: while the backup waits before its first data file, it references
# each part once, not once per file, and not at all after it is written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup_id=${CLICKHOUSE_TEST_UNIQUE_NAME}
# An archive is written by one thread in the order of the entries, so while the first data file waits, no entry with
# data has been written and released yet.
backup="Disk('backups', '${backup_id}.zip')"

# Wide parts with a file of their own for every file name, so that a reference per entry would show as many references
# per part.
${CLICKHOUSE_CLIENT} -m --query "
CREATE TABLE t (x UInt32, s String) ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
SYSTEM STOP MERGES t;
INSERT INTO t VALUES (1, 'a');
INSERT INTO t VALUES (2, 'b');
INSERT INTO t VALUES (3, 'c');
CREATE TABLE refcounts (phase String, name String, refcount UInt64) ENGINE = Memory;
"

# The table holds its parts too, with a number of references of its own, and a background thread can hold a part for
# a moment. So the refcounts during the backup are compared with those after it, each the minimum of several samples.
function sample_refcounts()
{
    local phase="$1"
    for _ in {1..10}; do
        ${CLICKHOUSE_CLIENT} --query "
            INSERT INTO refcounts SELECT '${phase}', name, refcount FROM system.parts
            WHERE database = currentDatabase() AND table = 't' AND active"
    done
}

function wait_status()
{
    local operation_id="$1"
    local timeout=60
    local start=$EPOCHSECONDS
    while clickhouse_test_time_left; do
        local current_status
        current_status=$(${CLICKHOUSE_CLIENT} --query "SELECT status FROM system.backups WHERE id='${operation_id}'")
        if [ "${current_status}" != "CREATING_BACKUP" ]; then
            echo "${current_status}"
            break
        fi
        if ((EPOCHSECONDS-start > timeout )); then
            echo "Timeout while waiting for operation ${operation_id} to finish. The current status is ${current_status}."
            exit 1
        fi
        sleep 0.1
    done
}

# The first pause stops the backup at the end of opening the destination, before it collects the entries. The second
# one is enabled only then, so it stops the backup at the check of the lock before the first data file, when all the
# entries exist.
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT backup_pause_after_lock_file_creation"
${CLICKHOUSE_CLIENT} --query "BACKUP TABLE t TO $backup SETTINGS id='${backup_id}' ASYNC FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT backup_pause_after_lock_file_creation PAUSE"
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT backup_pause_before_reading_file_contents"
${CLICKHOUSE_CLIENT} --query "SYSTEM NOTIFY FAILPOINT backup_pause_after_lock_file_creation"
${CLICKHOUSE_CLIENT} --query "SYSTEM WAIT FAILPOINT backup_pause_before_reading_file_contents PAUSE"

sample_refcounts during

${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT backup_pause_before_reading_file_contents"
${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT backup_pause_after_lock_file_creation"
wait_status "${backup_id}"

sample_refcounts after
${CLICKHOUSE_CLIENT} --query "
SELECT count(), min(during - after), max(during - after) FROM
(
    SELECT name, minIf(refcount, phase = 'during') AS during, minIf(refcount, phase = 'after') AS after
    FROM refcounts GROUP BY name
)"

${CLICKHOUSE_CLIENT} --query "RESTORE TABLE t AS t_restored FROM $backup" | grep -o "RESTORED"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM t_restored ORDER BY x"
