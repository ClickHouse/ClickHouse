#!/usr/bin/env bash
# Tags: long, no-asan, no-tsan, no-msan
# long: the test writes about 30 thousand files and backs up 21 thousand of them to a disk, which takes minutes under
# the thread fuzzer of the flaky check with several copies of the test at once, and seconds elsewhere.
# no-asan, no-tsan, no-msan: the memory tracker does not count `operator new` under these sanitizers, as in
# 00877_memory_limit_for_new_delete.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A BACKUP with many files must fail at the memory limit of the query instead of growing past it. Its per-file state is
# allocated with `operator new`, which the memory tracker counts but does not refuse at the limit, so without explicit
# checks such a backup completes with several times the limit in use.
# The tables are on the local disk: with tables on S3 by default, writing all their files takes minutes.

# A backup of a database of many small tables: each table has fewer than 1000 files, but all of them together do not fit
# in the limit, and the backup fails while it collects them. 40 tables of 8 wide parts of 11 columns make about 9
# thousand files.
small_columns=$(seq 1 10 | sed 's/.*/c& UInt64/' | paste -sd, -)
small_values=$(seq 1 10 | sed 's/.*/number/' | paste -sd, -)
for i in $(seq 1 40); do
    echo "CREATE TABLE small_$i (k UInt64, $small_columns) ENGINE = MergeTree ORDER BY k
        SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
        INSERT INTO small_$i SELECT number, $small_values FROM numbers(8)
        SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_block_size = 1;"
done | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT -q "SELECT count(), max(c) < 1000 FROM (SELECT table, sum(files) AS c FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table)"

# The tables are collected in parallel, and a thread reports its memory to the query only in steps of
# `max_untracked_memory`, so with small tables most of the memory would be unreported at the checks.
database_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_database"
$CLICKHOUSE_CLIENT --max_memory_usage 2M --max_untracked_memory 0 -q "BACKUP DATABASE ${CLICKHOUSE_DATABASE} TO Null SETTINGS id = '$database_id'" >/dev/null 2>&1

$CLICKHOUSE_CLIENT -q "SELECT status, error LIKE '%MEMORY_LIMIT_EXCEEDED%', error LIKE '%While collecting data of%' FROM system.backups WHERE id = '$database_id'"

# A backup of one table with many files. 100 wide parts of 101 columns make about 21 thousand files, about 19 MiB of
# backup entries.
columns=$(seq 1 100 | sed 's/.*/c& UInt64/' | paste -sd, -)
values=$(seq 1 100 | sed 's/.*/number/' | paste -sd, -)

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (k UInt64, $columns) ENGINE = MergeTree ORDER BY k
    SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
        min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1"

# One insert thread: each thread writes its own part with buffers for all 101 columns, and one thread per core of a large
# machine does not fit in the memory limit of a test.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO t SELECT number, $values FROM numbers(100)
    SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_block_size = 1, max_insert_threads = 1"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active"

backup_id="${CLICKHOUSE_TEST_UNIQUE_NAME}"
$CLICKHOUSE_CLIENT --max_memory_usage 5M -q "BACKUP TABLE t TO Null SETTINGS id = '$backup_id'" >/dev/null 2>&1

$CLICKHOUSE_CLIENT -q "SELECT status, error LIKE '%MEMORY_LIMIT_EXCEEDED%' FROM system.backups WHERE id = '$backup_id'"

# An incremental backup of a small table, whose base backup has all those files: the state of the base backup does not
# fit in the limit either, and the backup fails before it writes anything.
base_backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_base')"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t TO $base_backup FORMAT Null"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE s (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'default';
    INSERT INTO s VALUES (1)"

incremental_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_incremental"
$CLICKHOUSE_CLIENT --max_memory_usage 1M -q "BACKUP TABLE s TO Null SETTINGS id = '$incremental_id', base_backup = $base_backup" >/dev/null 2>&1

$CLICKHOUSE_CLIENT -q "SELECT status, error LIKE '%MEMORY_LIMIT_EXCEEDED%' FROM system.backups WHERE id = '$incremental_id'"
