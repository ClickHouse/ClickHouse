#!/usr/bin/env bash
# Tags: zookeeper, long, no-asan, no-tsan, no-msan, no-shared-merge-tree
# long: the test writes about 9 thousand files of 40 replicated tables and collects them for a backup, which takes
# minutes under the thread fuzzer of the flaky check with several copies of the test at once, and seconds elsewhere.
# no-asan, no-tsan, no-msan: the memory tracker does not count `operator new` under these sanitizers, as in
# 00877_memory_limit_for_new_delete.
# no-shared-merge-tree: the tables are on the local disk, which `SharedMergeTree` does not support. The local disk is
# needed: with `MergeTree` tables of this shape on object storage, the backup fails at the limit already when it reads
# their parts, with or without the check of the count.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A BACKUP of a database of many small `ReplicatedMergeTree` tables must fail at the memory limit of the query while it
# collects the tables. Such a table keeps the backup entries of its parts until all tables are collected, and each table
# has fewer than 1000 files, so the limit is checked only by the count of the entries of all tables together.
# 40 tables of 8 wide parts of 11 columns make about 9 thousand files.

columns=$(seq 1 10 | sed 's/.*/c& UInt64/' | paste -sd, -)
values=$(seq 1 10 | sed 's/.*/number/' | paste -sd, -)
for i in $(seq 1 40); do
    echo "CREATE TABLE t_$i (k UInt64, $columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_$i', 'r1') ORDER BY k
        SETTINGS storage_policy = 'default', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
            min_bytes_for_full_part_storage = 0, max_bytes_to_merge_at_max_space_in_pool = 1;
        INSERT INTO t_$i SELECT number, $values FROM numbers(8)
        SETTINGS max_block_size = 1, min_insert_block_size_rows = 1, max_insert_block_size = 1;"
done | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT -q "SELECT count(), max(c) < 1000 FROM (SELECT table, sum(files) AS c FROM system.parts WHERE database = currentDatabase() AND active GROUP BY table)"

# The tables are collected in parallel, and a thread reports its memory to the query only in steps of
# `max_untracked_memory`, so with small tables most of the memory would be unreported at the checks.
backup_id="${CLICKHOUSE_TEST_UNIQUE_NAME}"
$CLICKHOUSE_CLIENT --max_memory_usage 2M --max_untracked_memory 0 -q "BACKUP DATABASE ${CLICKHOUSE_DATABASE} TO Null SETTINGS id = '$backup_id'" >/dev/null 2>&1

$CLICKHOUSE_CLIENT -q "SELECT status, error LIKE '%MEMORY_LIMIT_EXCEEDED%', error LIKE '%While collecting data of%' FROM system.backups WHERE id = '$backup_id'"
