#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: an INSERT probes before it takes the partition's write lock. In each case but the last another write commits between
# that probe and the lock. The INSERT writes key 1, which exists, and key 3.
# Red if key 1 is there twice (`overwrite`) or the new row is lost (`ignore`).
# no-parallel: the failpoints are server-wide.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1 --async_insert 0"

# Holds an INSERT after its last probe without the lock, before the lock.
BEFORE_LOCK="unique_key_insert_pause_before_partition_guard"
# Holds an INSERT under the lock, its part active and not committed.
UNDER_LOCK="unique_key_insert_pause_before_commit"

cleanup() {
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $BEFORE_LOCK" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $UNDER_LOCK" 2>/dev/null || true
    wait
}
trap cleanup EXIT

query() { $CLICKHOUSE_CLIENT --max_execution_time 60 --query "$1"; }

create() {
    query "DROP TABLE IF EXISTS uk_early SYNC"
    query "CREATE TABLE uk_early (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k UNIQUE KEY (k)
           SETTINGS unique_key_conflict_action = '$1'"
    query "SYSTEM STOP MERGES uk_early"
    query "INSERT INTO uk_early VALUES (1, 10)"
    query "INSERT INTO uk_early VALUES (2, 20)"
}

wait_for_pause() {
    timeout 60 $CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $1 PAUSE" || { echo "nothing reached $1"; exit 1; }
}

# Starts the INSERT under test in the background.
start_insert() {
    query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$RANDOM$RANDOM"
    $CLICKHOUSE_CLIENT --query_id "$query_id" --query "INSERT INTO uk_early VALUES (1, 11), (3, 31)" &
    insert_pid=$!
}

# Prints `$1` over the messages of the INSERT under test that are like `$2`.
from_insert_log() {
    query "SYSTEM FLUSH LOGS text_log"
    query "SELECT $1 FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$query_id' AND message LIKE '%$2%'"
}

# Returns once the INSERT under test has logged `$1`.
wait_for_insert_log() {
    for _ in {1..300}; do
        [[ $(from_insert_log "count() > 0" "$1") == 1 ]] && return
        sleep 0.2
    done
    echo "the INSERT never logged '$1'"
    exit 1
}

# Lets everything go; prints the table once the INSERT has succeeded.
finish() {
    query "SYSTEM DISABLE FAILPOINT $BEFORE_LOCK"
    query "SYSTEM DISABLE FAILPOINT $UNDER_LOCK"
    wait "$insert_pid"
    wait
    query "SELECT '$1', groupArray((k, v)) FROM (SELECT k, v FROM uk_early ORDER BY k, v)"
}

# Prints the bitmaps in the INSERT's part (the newest one) and `CHECK TABLE`.
show_on_disk() {
    query "SELECT '$1 bitmaps', unique_key_bitmap_versions FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_early' AND active ORDER BY min_block_number DESC LIMIT 1"
    query "CHECK TABLE uk_early SETTINGS check_query_single_value_result = 1"
}

# 1. A merge replaces the part that holds key 1: the row is found again in the merged part.
create overwrite
query "SYSTEM ENABLE FAILPOINT $BEFORE_LOCK"
start_insert
wait_for_pause $BEFORE_LOCK
query "SYSTEM START MERGES uk_early"
query "OPTIMIZE TABLE uk_early FINAL"
query "SYSTEM STOP MERGES uk_early"
finish "merge"
show_on_disk "merge"

# 2. Another INSERT writes the same two keys. Its part is active and not committed during the first probe.
create overwrite
query "SYSTEM ENABLE FAILPOINT $UNDER_LOCK"
query "INSERT INTO uk_early VALUES (1, 12), (3, 32)" &
wait_for_pause $UNDER_LOCK
start_insert
wait_for_insert_log "waiting for the partition guard"
finish "insert"

# 3. A DELETE kills the row that was found. It adds no rows, so nothing is left to probe under the lock.
# `UniqueKeyDedupProbes` counts each row of the INSERT once.
create ignore
query "SYSTEM ENABLE FAILPOINT $BEFORE_LOCK"
start_insert
wait_for_pause $BEFORE_LOCK
query "DELETE FROM uk_early WHERE k = 1"
finish "delete"
from_insert_log "extract(message, 'probed .*')" "under the partition guard"
query "SYSTEM FLUSH LOGS query_log"
query "SELECT 'UniqueKeyDedupProbes', ProfileEvents['UniqueKeyDedupProbes'] FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$query_id' AND type != 'QueryStart'
        AND event_date >= yesterday()"

# 4. The part is merged and the row is deleted from the merged part, so nothing marks it dead in the old one.
create ignore
query "SYSTEM ENABLE FAILPOINT $BEFORE_LOCK"
start_insert
wait_for_pause $BEFORE_LOCK
query "SYSTEM START MERGES uk_early"
query "OPTIMIZE TABLE uk_early FINAL"
query "DELETE FROM uk_early WHERE k = 1"
finish "merge and delete"

# 5. A merge replaces the parts while the INSERT waits behind another one: red if the INSERT does not probe again while
# it is pending. Two parts, the merged one and the other INSERT's, would then be left to probe under the lock.
create overwrite
query "SYSTEM ENABLE FAILPOINT $BEFORE_LOCK"
query "INSERT INTO uk_early VALUES (9, 90)" &
wait_for_pause $BEFORE_LOCK
start_insert
wait_for_insert_log "waiting for the partition guard"
query "SYSTEM START MERGES uk_early"
query "OPTIMIZE TABLE uk_early FINAL"
finish "merge while queued"
from_insert_log "'fewer than 2 parts under the lock', toUInt64(extract(message, '([0-9]+) of them under')) < 2" "under the partition guard"

# 6. A DELETE kills the row that the INSERT was to replace: red if the bitmap written before the lock stays in the part.
create overwrite
query "SYSTEM ENABLE FAILPOINT $BEFORE_LOCK"
start_insert
wait_for_pause $BEFORE_LOCK
query "DELETE FROM uk_early WHERE k = 1"
finish "delete under overwrite"
show_on_disk "delete under overwrite"

# 7. Nothing else is written: red if the INSERT does not write its bitmap before the lock, or writes it twice.
create overwrite
query "SYSTEM ENABLE FAILPOINT $BEFORE_LOCK"
start_insert
wait_for_pause $BEFORE_LOCK
from_insert_log "'bitmaps written before the lock', count()" "wrote a %-row delete bitmap"
finish "no change"
from_insert_log "'bitmaps written', count()" "wrote a %-row delete bitmap"

query "DROP TABLE uk_early SYNC"
