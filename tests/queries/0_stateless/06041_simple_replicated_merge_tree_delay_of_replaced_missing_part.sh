#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test stops the sends of one replica: in a `Replicated` database the tables have replicas
# on the other servers as well, and the lagging replica can obtain the parts from them.

# The delay of a replica is the time since which it does not have the rows of some part of the common set of parts.
# A merge or a mutation that is assigned by another replica replaces such a part with a new one. The replica has neither of them,
# and it is as stale as it was: its delay must not start from zero again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
function wait_for_absolute_delay()
{
    local table=$1
    local delay=$2
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT absolute_delay >= $delay FROM system.replicas WHERE database = currentDatabase() AND table = '$table'")" == "1" ] && return
        sleep 0.2
    done
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64, value UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64, value UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    -- The second replica is behind: it does not have a part that the first replica has.
    SYSTEM STOP FETCHES r2;
    INSERT INTO r1 VALUES (1, 1);
    SYSTEM SYNC REPLICA r2 PULL;
"

wait_for_absolute_delay r2 3

STALE_SETTINGS="prefer_localhost_replica = 1, max_replica_delay_for_distributed_queries = 2, fallback_to_stale_replicas_for_distributed_queries = 0, enable_parallel_replicas = 0"

$CLICKHOUSE_CLIENT -q "
    SELECT 'the replica is behind', absolute_delay >= 3 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';

    -- The first replica merges the part with a new part.
    INSERT INTO r1 VALUES (2, 2);
    OPTIMIZE TABLE r1 FINAL;
    SELECT 'parts', arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;

    SYSTEM SYNC REPLICA r2 PULL;
    SELECT 'after the merge', absolute_delay >= 3 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';
    SELECT count() FROM remote('127.0.0.1', currentDatabase(), r2) SETTINGS $STALE_SETTINGS; -- { serverError ALL_REPLICAS_ARE_STALE }

    -- And it mutates the result of the merge.
    ALTER TABLE r1 UPDATE value = value + 10 WHERE 1 SETTINGS mutations_sync = 1;
    SELECT 'parts', arraySort(groupArray(name)) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active;

    SYSTEM SYNC REPLICA r2 PULL;
    SELECT 'after the mutation', absolute_delay >= 3 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';
    SELECT count() FROM remote('127.0.0.1', currentDatabase(), r2) SETTINGS $STALE_SETTINGS; -- { serverError ALL_REPLICAS_ARE_STALE }

    -- The replica obtains the rows.
    SYSTEM START FETCHES r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'the replica has caught up', absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';
    SELECT 'rows', count(), sum(value) FROM remote('127.0.0.1', currentDatabase(), r2) SETTINGS $STALE_SETTINGS;

    -- A part is added while the second replica is not running. The first replica does not send it,
    -- so the second replica does not obtain it when it starts.
    SYSTEM STOP REPLICATED SENDS r1;
    DETACH TABLE r2;
    INSERT INTO r1 VALUES (3, 3);
"

sleep 3
attach_time=$($CLICKHOUSE_CLIENT -q "SELECT toUnixTimestamp(now())")

$CLICKHOUSE_CLIENT -q "
    ATTACH TABLE r2;
    SYSTEM SYNC REPLICA r2 PULL;
"

# The replica has found out about the part just now, but the part is older: the delay is greater than the time since the replica has started.
# The replica reads the creation time of the part in background, and the state is printed after that,
# so a timeout shows up as a difference with the reference.
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT absolute_delay >= toUnixTimestamp(now()) - $attach_time + 2 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2'")" == "1" ] && break
    sleep 0.2
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'the replica has started', absolute_delay >= toUnixTimestamp(now()) - $attach_time + 2 FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';

    SYSTEM START REPLICATED SENDS r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'the replica has caught up', absolute_delay FROM system.replicas WHERE database = currentDatabase() AND table = 'r2';
    SELECT 'rows', count(), sum(value) FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
