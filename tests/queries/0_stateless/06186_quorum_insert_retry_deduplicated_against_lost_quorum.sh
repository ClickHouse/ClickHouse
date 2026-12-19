#!/usr/bin/env bash
# Tags: replica, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag no-shared-merge-tree: SharedMergeTree has no insert quorum.
# Tag no-replicated-database: three explicit replicas share one ZooKeeper path.
# Tag no-simple-replicated-merge-tree: the test checks the `quorum/failed_parts` node of `ReplicatedMergeTree`; `SimpleReplicatedMergeTree` has a different quorum.

# A quorum INSERT retried on another replica is deduplicated against the part of the original INSERT and waits for its
# quorum. When that quorum is marked as failed instead, no replica keeps the data, so the retry must not return OK.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function run_scenario()
{
    local name=$1
    local async=$2
    local zk="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name"
    local settings="insert_keeper_fault_injection_probability = 0, deduplicate_insert = 'enable', insert_quorum = 2, insert_quorum_parallel = 1, async_insert = $async"
    if [[ $async == 1 ]]; then
        settings="$settings, wait_for_async_insert = 1, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 200, async_insert_use_deduplication_cache = 1"
    fi

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE ${name}_r1 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name', 'r1') ORDER BY s;
        CREATE TABLE ${name}_r2 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name', 'r2') ORDER BY s;
        CREATE TABLE ${name}_r3 (s String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$name', 'r3') ORDER BY s;
        SYSTEM STOP FETCHES ${name}_r1;
        SYSTEM STOP FETCHES ${name}_r3;
    "

    # The original INSERT commits all_0_0_0 on r2 only, the quorum is not reached.
    echo "$name original: $($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_r2 SETTINGS $settings, insert_quorum_timeout = 0 VALUES ('a')" 2>&1 | grep -o -m1 UNKNOWN_STATUS_OF_INSERT)"
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '${name}_r2' AND active"
    $CLICKHOUSE_CLIENT -q "DETACH TABLE ${name}_r2"

    # The retry on r3 is a duplicate of all_0_0_0 and waits for its quorum.
    local query_id="${name}_${CLICKHOUSE_DATABASE}_${RANDOM}${RANDOM}"
    local out="${CLICKHOUSE_TMP}/${name}_${CLICKHOUSE_DATABASE}.out"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "INSERT INTO ${name}_r3 SETTINGS $settings, insert_quorum_timeout = 600000 VALUES ('a')" > "$out" 2>&1 &
    local retry_pid=$!

    # An async insert waits in a separate flush query, which names the table with its database.
    local waiting=0
    for _ in {1..600}; do
        [[ "$($CLICKHOUSE_CLIENT -q "
            SELECT count() FROM system.processes
            WHERE ProfileEvents['QuorumParts'] > 0
                AND (query_id = '$query_id' OR position(query, currentDatabase() || '.${name}_r3 ') > 0)")" == "1" ]] && { waiting=1; break; }
        sleep 0.1
    done
    echo "$name waiting for quorum: $waiting"

    # No active replica has all_0_0_0, so r1 marks its quorum as failed.
    $CLICKHOUSE_CLIENT -q "SYSTEM START FETCHES ${name}_r1"
    wait "$retry_pid"
    if grep -q UNKNOWN_STATUS_OF_INSERT "$out"; then
        echo "$name retry: UNKNOWN_STATUS_OF_INSERT"
    elif [[ -s $out ]]; then
        echo "$name retry: $(head -n 1 "$out")"
    else
        echo "$name retry: OK"
    fi
    rm -f "$out"

    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM merge(currentDatabase(), '^${name}_r[13]\$');
        SELECT name FROM system.zookeeper WHERE path = '$zk/quorum/failed_parts';
    "

    # The quorum failure removed the hashes of all_0_0_0 in Keeper; an async retry may first meet the stale cache entry and fail with UNKNOWN_STATUS_OF_INSERT, then writes.
    local next_out=""
    local next_rc=1
    for _ in {1..50}; do
        next_out=$($CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_r3 SETTINGS $settings VALUES ('a')" 2>&1)
        next_rc=$?
        [[ $next_rc == 0 ]] && break
        grep -q UNKNOWN_STATUS_OF_INSERT <<< "$next_out" || break
        sleep 0.1
    done
    if [[ $next_rc == 0 ]]; then
        echo "$name next retry: OK"
    else
        echo "$name next retry: $(head -n 1 <<< "$next_out")"
    fi

    $CLICKHOUSE_CLIENT --receive_timeout 60 -q "
        ATTACH TABLE ${name}_r2;
        SYSTEM START FETCHES ${name}_r3;
        SYSTEM SYNC REPLICA ${name}_r1;
        SYSTEM SYNC REPLICA ${name}_r2;
        SYSTEM SYNC REPLICA ${name}_r3;
        SELECT reason FROM system.detached_parts WHERE database = currentDatabase() AND table = '${name}_r2';
        SELECT _table, s FROM merge(currentDatabase(), '^${name}_r[123]\$') ORDER BY ALL;
        DROP TABLE ${name}_r1 SYNC;
        DROP TABLE ${name}_r2 SYNC;
        DROP TABLE ${name}_r3 SYNC;
    "
}

run_scenario sync 0
run_scenario async 1
