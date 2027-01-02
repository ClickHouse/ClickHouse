#!/usr/bin/env bash
# Tags: replica, no-replicated-database, no-shared-merge-tree
# Tag no-replicated-database, no-shared-merge-tree: the test holds an entry in the replication queue of `ReplicatedMergeTree`.

# A mutation that is assigned to a part before a change of a default (see `freeze_column_defaults_on_alter`) can be
# executed after the change. The part it writes is at the metadata version of the change, so the mutation records the
# frozen default itself, and it reads the column with the frozen default as well.
#
# It does not record a default that the mutation of the change discards itself (`CLEAR COLUMN` in the same `ALTER`):
# the part it writes has passed the `ALTER`, so nothing would discard the recorded default until that mutation is executed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mergetree_mutations.lib
. "$CUR_DIR"/mergetree_mutations.lib

function wait_for_query_result()
{
    local query=$1
    local expected=$2

    for _ in {1..600}; do
        [ "$($CLICKHOUSE_CLIENT --query "$query")" == "$expected" ] && return 0
        sleep 0.2
    done

    echo "Timed out waiting for the result '$expected' of the query: $query"
    return 1
}

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t_frozen_q1 SYNC;
    DROP TABLE IF EXISTS t_frozen_q2 SYNC;
    DROP TABLE IF EXISTS t_frozen_q3 SYNC;

    CREATE TABLE t_frozen_q1 (x UInt8, s String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_q1', 'r1') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;
    CREATE TABLE t_frozen_q2 (x UInt8, s String)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_q2', 'r1') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;

    -- With max_replicated_mutations_in_queue = 1, the mutation of the change is not assigned while the first one is in the queue.
    CREATE TABLE t_frozen_q3 (x UInt8, v UInt8)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_frozen_q3', 'r1') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, max_replicated_mutations_in_queue = 1,
        merge_selecting_sleep_ms = 100, max_merge_selecting_sleep_ms = 200;

    INSERT INTO t_frozen_q1 VALUES (1, '');
    INSERT INTO t_frozen_q2 VALUES (1, '');
    INSERT INTO t_frozen_q3 VALUES (1, 1);
    ALTER TABLE t_frozen_q1 ADD COLUMN y String DEFAULT 'Hello' SETTINGS alter_sync = 2;
    ALTER TABLE t_frozen_q2 ADD COLUMN y String DEFAULT 'Hello' SETTINGS alter_sync = 2;
    ALTER TABLE t_frozen_q3 ADD COLUMN y String DEFAULT 'Hello' SETTINGS alter_sync = 2;

    -- The mutations are assigned to the parts, but not executed.
    SYSTEM STOP REPLICATION QUEUES t_frozen_q1;
    SYSTEM STOP REPLICATION QUEUES t_frozen_q2;
    SYSTEM STOP REPLICATION QUEUES t_frozen_q3;
    ALTER TABLE t_frozen_q1 UPDATE s = y WHERE 1 SETTINGS mutations_sync = 0;
    ALTER TABLE t_frozen_q2 MATERIALIZE COLUMN y SETTINGS mutations_sync = 0;
    ALTER TABLE t_frozen_q3 UPDATE v = v + 1 WHERE 1 SETTINGS mutations_sync = 0;
"

for table in t_frozen_q1 t_frozen_q2 t_frozen_q3; do
    wait_for_query_result "SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = '$table' AND type = 'MUTATE_PART'" "1"
done

# The default is changed: the metadata is altered, while the mutations still wait.
$CLICKHOUSE_CLIENT --query "
    SYSTEM STOP MERGES t_frozen_q1;
    SYSTEM STOP MERGES t_frozen_q2;
    SYSTEM STOP MERGES t_frozen_q3;
    SYSTEM START REPLICATION QUEUES t_frozen_q1;
    SYSTEM START REPLICATION QUEUES t_frozen_q2;
    SYSTEM START REPLICATION QUEUES t_frozen_q3;
    ALTER TABLE t_frozen_q1 MODIFY COLUMN y DEFAULT 'World' SETTINGS alter_sync = 0;
    ALTER TABLE t_frozen_q2 MODIFY COLUMN y DEFAULT 'World' SETTINGS alter_sync = 0;
    ALTER TABLE t_frozen_q3 MODIFY COLUMN y DEFAULT 'World', CLEAR COLUMN y SETTINGS alter_sync = 0;
"

for table in t_frozen_q1 t_frozen_q2 t_frozen_q3; do
    wait_for_query_result "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = '$table' AND name = 'y' AND default_expression LIKE '%World%'" "1"
done

$CLICKHOUSE_CLIENT --query "
    SELECT 'q1 pending', * FROM t_frozen_q1 ORDER BY x;
    SELECT 'q2 pending', * FROM t_frozen_q2 ORDER BY x;
    SELECT 'q3 pending', * FROM t_frozen_q3 ORDER BY x;
    SYSTEM START MERGES t_frozen_q1;
    SYSTEM START MERGES t_frozen_q2;

    -- Only the first mutation is executed: the mutation of the change is not assigned.
    ALTER TABLE t_frozen_q3 MODIFY SETTING max_replicated_mutations_in_queue = 0;
    SYSTEM START MERGES t_frozen_q3;
"

wait_for_query_result "SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_frozen_q3' AND type = 'MUTATE_PART'" "0"

$CLICKHOUSE_CLIENT --query "
    SELECT 'q3 the first mutation is executed', * FROM t_frozen_q3 ORDER BY x;
    SELECT 'q3 the mutation of the change is done', max(is_done) FROM system.mutations
    WHERE database = currentDatabase() AND table = 't_frozen_q3' AND command LIKE '%CLEAR COLUMN%';
    ALTER TABLE t_frozen_q3 MODIFY SETTING max_replicated_mutations_in_queue = 8;
"

wait_for_all_mutations "t_frozen_q1"
wait_for_all_mutations "t_frozen_q2"
wait_for_all_mutations "t_frozen_q3"

$CLICKHOUSE_CLIENT --query "
    -- The new part of q2 is not merged with the mutated one, so the parts below are both counted.
    SYSTEM STOP MERGES t_frozen_q2;
    INSERT INTO t_frozen_q1 (x) VALUES (2);
    INSERT INTO t_frozen_q2 (x) VALUES (2);
    INSERT INTO t_frozen_q3 (x) VALUES (2);
    SELECT 'q1 executed', * FROM t_frozen_q1 ORDER BY x;
    SELECT 'q2 executed', * FROM t_frozen_q2 ORDER BY x;
    SELECT 'q3 executed', * FROM t_frozen_q3 ORDER BY x;
    SELECT 'q2', 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
    WHERE database = currentDatabase() AND table = 't_frozen_q2' AND active AND column IN ('x', 'y');

    DROP TABLE t_frozen_q1 SYNC;
    DROP TABLE t_frozen_q2 SYNC;
    DROP TABLE t_frozen_q3 SYNC;
"
