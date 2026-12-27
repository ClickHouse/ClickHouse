#!/usr/bin/env bash
# Tags: replica, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: the test reads the nodes of `ReplicatedMergeTree` in Keeper and its replication queue
# Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
# Tag no-replicated-database: three explicit replicas share one ZooKeeper path.

# A parallel quorum INSERT commits all_0_0_0 on r2 only, and r2 merges or mutates it before it goes away. The covering
# part on the inactive r2 still holds the rows, so the quorum must stay pending and keep the deduplication hashes: a
# retry is deduplicated, and the quorum is reached through the covering part when r2 is back.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function zk_children()
{
    $CLICKHOUSE_CLIENT -q "SELECT groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$1' ORDER BY name)"
}

function run_leg()
{
    local name=$1
    local zk="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name"
    local settings="insert_keeper_fault_injection_probability = 0, deduplicate_insert = 'enable'"
    local quorum="insert_quorum = 2, insert_quorum_parallel = 1, insert_quorum_timeout = 0"

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE ${name}_r1 (s String, v UInt8 DEFAULT 0) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name', 'r1') ORDER BY s;
        CREATE TABLE ${name}_r2 (s String, v UInt8 DEFAULT 0) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name', 'r2') ORDER BY s;
        CREATE TABLE ${name}_r3 (s String, v UInt8 DEFAULT 0) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name', 'r3') ORDER BY s;
        SYSTEM STOP FETCHES ${name}_r1;
        SYSTEM STOP FETCHES ${name}_r3;
        SYSTEM STOP MERGES ${name}_r1;
        SYSTEM STOP MERGES ${name}_r3;
    "

    if [[ $name == merge ]]; then
        # Two async inserts squashed into all_0_0_0 with two deduplication hashes, which r2 merges into all_0_0_1.
        local async="$settings, $quorum, async_insert = 1, wait_for_async_insert = 0, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 600000"
        $CLICKHOUSE_CLIENT -q "
            INSERT INTO ${name}_r2 (s) SETTINGS $async VALUES ('a');
            INSERT INTO ${name}_r2 (s) SETTINGS $async VALUES ('b');
        "
        # The flush that misses the quorum logs its error on the server.
        $CLICKHOUSE_CLIENT --send_logs_level fatal -q "SYSTEM FLUSH ASYNC INSERT QUEUE ${name}_r2"
        $CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE ${name}_r2 FINAL SETTINGS alter_sync = 1"
    else
        # A synchronous insert commits all_0_0_0, which r2 mutates into all_0_0_0_1.
        echo "$name insert: $($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_r2 (s) SETTINGS $settings, $quorum VALUES ('a')" 2>&1 | grep -o -m1 UNKNOWN_STATUS_OF_INSERT)"
        $CLICKHOUSE_CLIENT -q "ALTER TABLE ${name}_r2 UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 1"
    fi
    echo "$name parts on r2: $($CLICKHOUSE_CLIENT -q "SELECT groupArray(name) FROM (SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '${name}_r2' AND active ORDER BY name)")"
    echo "$name hashes: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$zk/deduplication_hashes'")"

    # The GET_PART of all_0_0_0 is in r3's queue, then r2 goes away and r3 tries it: no active replica has all_0_0_0.
    $CLICKHOUSE_CLIENT -q "
        SYSTEM SYNC REPLICA ${name}_r3 PULL;
        DETACH TABLE ${name}_r2;
        SYSTEM START FETCHES ${name}_r3;
    "
    # Wait until the entry is gone or has started twice: num_tries counts started attempts, which never overlap.
    local tried=0
    for _ in {1..600}; do
        [[ "$($CLICKHOUSE_CLIENT -q "
            SELECT count() FROM system.replication_queue
            WHERE database = currentDatabase() AND table = '${name}_r3' AND type = 'GET_PART' AND new_part_name = 'all_0_0_0'
                AND num_tries < 2")" == "0" ]] && { tried=1; break; }
        sleep 0.1
    done
    echo "$name tried: $tried"

    # The covering part on r2 holds the rows, so the quorum is not failed and the hashes are kept.
    echo "$name failed parts: $(zk_children "$zk/quorum/failed_parts")"
    echo "$name hashes: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper WHERE path = '$zk/deduplication_hashes'")"
    echo "$name pending quorum: $(zk_children "$zk/quorum/parallel")"

    # The client's retries on r3 are deduplicated.
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_r3 (s) SETTINGS $settings, async_insert = 0 VALUES ('a')"
    if [[ $name == merge ]]; then
        $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_r3 (s) SETTINGS $settings, async_insert = 0 VALUES ('b')"
    fi
    echo "$name rows on r3 after retry: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM ${name}_r3")"

    # r2 is back: the covering part is fetched, which reaches the quorum of all_0_0_0, and every row is there once.
    $CLICKHOUSE_CLIENT -q "
        ATTACH TABLE ${name}_r2;
        SYSTEM START FETCHES ${name}_r1;
        SYSTEM START MERGES ${name}_r1;
        SYSTEM START MERGES ${name}_r3;
        SYSTEM SYNC REPLICA ${name}_r1;
        SYSTEM SYNC REPLICA ${name}_r2;
        SYSTEM SYNC REPLICA ${name}_r3;
    "
    echo "$name pending quorum after r2 is back: $(zk_children "$zk/quorum/parallel")"
    echo "$name failed parts after r2 is back: $(zk_children "$zk/quorum/failed_parts")"
    $CLICKHOUSE_CLIENT -q "
        SELECT _table, s, v, count() FROM merge(currentDatabase(), '^${name}_r[123]\$') GROUP BY ALL ORDER BY ALL;
        DROP TABLE ${name}_r1 SYNC;
        DROP TABLE ${name}_r2 SYNC;
        DROP TABLE ${name}_r3 SYNC;
    "
}

run_leg merge
run_leg mutation
