#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database
# Tags no-parallel, no-fasttest: the test enables a server-wide failpoint.
# Tag no-shared-merge-tree: SharedMergeTree does not execute `DETACH PARTITION` through the replication queue.
# Tag no-replicated-database: other replicas and shards change the queue and the detached parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT wide_part_writer_fail_in_add_streams"' EXIT

# All parts are Wide, also the empty part that covers the detached ones, so writing it hits the failpoint.
# Keeper faults would give the parts other names.
$CLICKHOUSE_CLIENT --query "
    SET insert_keeper_fault_injection_probability = 0;
    DROP TABLE IF EXISTS t SYNC;
    CREATE TABLE t (x UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r1') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_level_for_wide_part = 0,
        max_postpone_time_for_failed_replicated_tasks_ms = 100;
    SYSTEM STOP MERGES t;
    INSERT INTO t VALUES (1);
    INSERT INTO t VALUES (2);
    SYSTEM ENABLE FAILPOINT wide_part_writer_fail_in_add_streams;
    ALTER TABLE t DETACH PARTITION tuple() SETTINGS alter_sync = 0;
"

failed=0
for _ in {1..200}; do
    failed=$($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.replication_queue
        WHERE database = currentDatabase() AND table = 't' AND type = 'DROP_RANGE'
            AND num_tries >= 2 AND last_exception LIKE '%FAULT_INJECTED%'")
    [[ "$failed" == "1" ]] && break
    sleep 0.3
done
echo "failed attempts: $failed"

$CLICKHOUSE_CLIENT --query "
    SYSTEM DISABLE FAILPOINT wide_part_writer_fail_in_add_streams;
    SYSTEM SYNC REPLICA t;

    SELECT 'rows after DETACH', count() FROM t;
    SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 't' ORDER BY name;

    ALTER TABLE t ATTACH PARTITION tuple();
    SELECT 'rows after ATTACH', count(), sum(x) FROM t;

    DROP TABLE t SYNC;
"
