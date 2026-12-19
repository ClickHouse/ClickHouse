#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table.

# A query that waits for a mutation on all replicas (mutations_sync = 2) fails if the mutation is killed
# before it is done on all replicas, also if the replica of the query has already applied the mutation.
#
# A replica with the `always_fetch_mutated_part` setting does not apply mutations, and it does not know about the failures
# of a mutation on the other replicas, so it does not wait for mutations.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;

    CREATE TABLE r1 (k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY k;
    CREATE TABLE r2 (k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY k;

    INSERT INTO r1 VALUES (1, 1);
    SYSTEM SYNC REPLICA r2;

    -- The second replica does not apply the mutation, and it does not fetch its result.
    SYSTEM STOP MERGES r2;
    SYSTEM STOP FETCHES r2;
"

$CLICKHOUSE_CLIENT -q "ALTER TABLE r1 UPDATE v = v + 10 WHERE 1 SETTINGS mutations_sync = 2" 2>&1 | grep -o -m1 "UNFINISHED" &

# The mutation is done on the first replica, and the query is waiting for the second replica.
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT is_done FROM system.mutations WHERE database = currentDatabase() AND table = 'r1'")" == "1" ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "KILL MUTATION WHERE database = currentDatabase() AND table = 'r2' FORMAT Null"

wait

$CLICKHOUSE_CLIENT -q "
    SELECT 'r1', v FROM r1;
    SELECT 'r2', v FROM r2;

    DROP TABLE r2 SYNC;
"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    CREATE TABLE r3 (k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY k
        SETTINGS always_fetch_mutated_part = 1;
    SYSTEM SYNC REPLICA r3;

    ALTER TABLE r3 UPDATE v = v + 100 WHERE 1 SETTINGS mutations_sync = 1; -- { serverError SUPPORT_IS_DISABLED }
    ALTER TABLE r3 UPDATE v = v + 100 WHERE 1 SETTINGS mutations_sync = 2; -- { serverError SUPPORT_IS_DISABLED }
    SELECT 'mutations', count() FROM system.mutations WHERE database = currentDatabase() AND table = 'r3' AND NOT is_done;

    -- The mutation is created, it is applied by the other replica.
    ALTER TABLE r3 UPDATE v = v + 100 WHERE 1 SETTINGS mutations_sync = 0;

    -- A replica that applies mutations waits for all replicas. The mutations are applied in the order of their versions.
    ALTER TABLE r1 UPDATE v = v + 1000 WHERE 1 SETTINGS mutations_sync = 2;
    SELECT 'r1', v FROM r1;
    SELECT 'r3', v FROM r3;

    DROP TABLE r1 SYNC;
    DROP TABLE r3 SYNC;
"
