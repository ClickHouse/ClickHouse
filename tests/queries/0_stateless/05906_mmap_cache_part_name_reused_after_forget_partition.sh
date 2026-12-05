#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-object-storage, no-fasttest
# no-replicated-database: the table has explicit `ReplicatedMergeTree` arguments.
# no-shared-merge-tree: the test relies on `FORGET PARTITION` removing the block numbers of a `ReplicatedMergeTree` partition.
# no-object-storage: mmap reads are for local files.
# no-fasttest: waits for the cleanup thread.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# After `FORGET PARTITION` the next `INSERT` writes a part with the name, path and file sizes of the dropped one.
# The mmapped file cache must not serve the dropped part's files to it.
READ="local_filesystem_read_method = 'mmap', min_bytes_to_use_mmap_io = 1, use_uncompressed_cache = 0, use_page_cache_for_local_disks = 0"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (p UInt8, k UInt64, s String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY k
    SETTINGS old_parts_lifetime = 0, cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
        min_bytes_for_full_part_storage = 0;
    INSERT INTO t SETTINGS insert_keeper_fault_injection_probability = 0 VALUES (1, 1, 'old');
    SELECT k, s FROM t SETTINGS $READ;
    ALTER TABLE t DROP PARTITION 1;
"

# Without `_state`, `system.parts` omits the parts that are being deleted, and `FORGET PARTITION` needs them gone.
while [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't' AND notEmpty(_state)") != 0 ]]; do
    sleep 0.5
done

$CLICKHOUSE_CLIENT -m -q "
    ALTER TABLE t FORGET PARTITION 1;
    INSERT INTO t SETTINGS insert_keeper_fault_injection_probability = 0 VALUES (1, 2, 'new');
    SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 't' AND active;
    SELECT k, s FROM t SETTINGS $READ, log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_read';
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['CreatedReadBufferMMap'] > 0 FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_read';
    DROP TABLE t SYNC;
"
