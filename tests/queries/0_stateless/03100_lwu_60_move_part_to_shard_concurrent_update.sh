#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-fasttest
# Tag zookeeper: ReplicatedMergeTree and the part move entries live in Keeper.
# Tag no-shared-merge-tree: SharedMergeTree does not move parts between shards.
# Tag no-replicated-database: the tables use their own Keeper paths and stop the fetches of single replicas.
# Tag no-fasttest: the move advances on a three second background poll, and one update sleeps for 12 s.

# MOVE PART ... TO SHARD copies a part without its patch parts, so a lightweight update of a part that is
# being moved is refused, an update that started before the move fails when it commits, and a patch that
# was committed before the move cancels the move, as does a missing pin.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One request per iteration paces the loop and an elapsed-time budget bounds it. The caller prints
# the final value, so a timeout shows up as a reference diff.
function wait_for()
{
    local query=$1 expected=$2
    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        case "$($CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "$query")" in
            "$expected"*) return ;;
        esac
    done
}

DST="/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst"
SRC="/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src"
COLUMNS="part_key Int64, id Int64, val Int64, tag String"
SETTINGS="PARTITION BY part_key ORDER BY (part_key, id) SETTINGS assign_part_uuids = 1, part_moves_between_shards_enable = 1,
    part_moves_between_shards_delay_seconds = 0, enable_block_number_column = 1, enable_block_offset_column = 1,
    always_fetch_merged_part = 0"
CLIENT="$CLICKHOUSE_CLIENT --enable_lightweight_update=1 --apply_patch_parts=1 --insert_keeper_fault_injection_probability=0"
# The query that rewrites Keeper nodes must run as written (the stress profile fuzzes every query).
ZK_WRITER="$CLIENT --ast_fuzzer_runs=0 --ast_fuzzer_any_query=0"
LOCKED="grep -o -m1 PART_IS_TEMPORARILY_LOCKED"

function part_of()
{
    $CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active AND partition_id = '$1'"
}

function move_state()
{
    echo "SELECT state FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src' AND part_name = '$1'"
}

# src_r2 never becomes leader, so only src runs the moves (case 6 needs a patch on another replica than that).
$CLIENT -q "
CREATE TABLE src ($COLUMNS) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src', 'r1') $SETTINGS;
CREATE TABLE src_r2 ($COLUMNS) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src', 'r2') $SETTINGS, replicated_can_become_leader = 0;
CREATE TABLE dst ($COLUMNS) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst', 'r1') $SETTINGS;
"

echo "case 1: updates of a part that is being moved"
$CLIENT -q "
SYSTEM STOP FETCHES src_r2;
INSERT INTO src VALUES (1, 1, 100, 'original'), (1, 2, 200, 'to_delete'), (2, 3, 300, 'other');
SYSTEM STOP FETCHES dst;
"
PART=$(part_of 1)
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'"
wait_for "SELECT count() > 0 FROM system.replication_queue
    WHERE database = currentDatabase() AND table = 'dst' AND type = 'CLONE_PART_FROM_SHARD'" 1
# The move passed SYNC_SOURCE while the second replica did not have the part yet.
$CLIENT -q "SELECT ($(move_state "$PART")), (SELECT count() FROM system.parts
    WHERE database = currentDatabase() AND table = 'src_r2' AND active AND partition_id = '1')"
$CLIENT -q "SYSTEM START FETCHES src_r2; SYSTEM SYNC REPLICA src_r2;"

$CLIENT -q "UPDATE src SET val = 999, tag = 'UPDATED' WHERE id = 1" 2>&1 | $LOCKED
$CLIENT -q "DELETE FROM src WHERE id = 2 SETTINGS lightweight_delete_mode = 'lightweight_update_force'" 2>&1 | $LOCKED
$CLIENT -q "UPDATE src_r2 SET val = 999, tag = 'UPDATED' WHERE id = 1" 2>&1 | $LOCKED
# Other partitions are not affected.
$CLIENT -q "UPDATE src SET tag = 'other_updated' WHERE part_key = 2 AND id = 3"

# src_r2 does not run the DROP_RANGE of SOURCE_DROP, which holds the move once the destination has attached the part.
$CLIENT -q "SYSTEM STOP REPLICATION QUEUES src_r2; SYSTEM START FETCHES dst;"
wait_for "SELECT state = 'SOURCE_DROP' FROM system.part_moves_between_shards
    WHERE database = currentDatabase() AND table = 'src' AND part_name = '$PART'" 1
$CLIENT -q "SELECT ($(move_state "$PART")), (SELECT count() FROM system.parts
    WHERE database = currentDatabase() AND table = 'dst' AND active AND partition_id = '1')"
$CLIENT -q "UPDATE dst SET val = 999, tag = 'UPDATED' WHERE id = 1" 2>&1 | $LOCKED
$CLIENT -q "DELETE FROM dst WHERE id = 2 SETTINGS lightweight_delete_mode = 'lightweight_update_force'" 2>&1 | $LOCKED
$CLIENT -q "SYSTEM START REPLICATION QUEUES src_r2"
wait_for "$(move_state "$PART")" DONE
$CLIENT -q "
SELECT ($(move_state "$PART"));
SELECT 'dst', * FROM dst ORDER BY id;
SELECT 'src', * FROM src ORDER BY id;
"
# After the move the part can be updated on the destination.
$CLIENT -q "
UPDATE dst SET val = 999, tag = 'UPDATED' WHERE id = 1;
DELETE FROM dst WHERE id = 2 SETTINGS lightweight_delete_mode = 'lightweight_update_force';
SELECT 'dst', * FROM dst ORDER BY id;
"

echo "case 2: an update that started before the move"
$CLIENT -q "
INSERT INTO src VALUES (3, 4, 400, 'slow'), (3, 5, 401, 'slow'), (3, 6, 402, 'slow'), (3, 7, 403, 'slow');
SYSTEM SYNC REPLICA src_r2;
"
PART=$(part_of 3)
$CLIENT --query_id "${CLICKHOUSE_DATABASE}_slow_update" -q "UPDATE src SET val = val + 1000, tag = 'UPDATED'
    WHERE part_key = 3 AND sleepEachRow(3) = 0
    SETTINGS allow_nondeterministic_mutations = 1, function_sleep_max_microseconds_per_block = 30000000" > "$CLICKHOUSE_TMP/slow_update.out" 2>&1 &
# The update has taken its snapshot once it has read the rows.
wait_for "SELECT count() > 0 FROM system.processes WHERE query_id = '${CLICKHOUSE_DATABASE}_slow_update' AND elapsed >= 1 AND read_rows > 0" 1
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'"
wait
$LOCKED < "$CLICKHOUSE_TMP/slow_update.out"
wait_for "$(move_state "$PART")" DONE
$CLIENT -q "
SELECT ($(move_state "$PART"));
SELECT 'dst', * FROM dst WHERE part_key = 3 ORDER BY id;
SELECT 'src', count() FROM src WHERE part_key = 3;
"

echo "case 3: a patch committed before the move"
$CLIENT -q "
INSERT INTO src VALUES (4, 8, 800, 'pre');
UPDATE src SET val = 888 WHERE part_key = 4;
"
PART=$(part_of 4)
# A check when the move is submitted may refuse it already; otherwise the move cancels itself.
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'" 2>/dev/null
wait_for "SELECT count() FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src'
    AND part_name = '$PART' AND state NOT IN ('DONE', 'CANCELLED')" 0
$CLIENT -q "
SELECT countIf(state != 'CANCELLED'), countIf(state = 'CANCELLED' AND last_exception NOT LIKE '%APPLY PATCHES%')
    FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src' AND part_name = '$PART';
SELECT 'src', * FROM src WHERE part_key = 4;
SELECT 'dst', count() FROM dst WHERE part_key = 4;
"
# The cancelled move does not keep the part pinned.
$CLIENT --mutations_sync=2 -q "ALTER TABLE src APPLY PATCHES IN PARTITION 4"
PART=$(part_of 4)
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'"
wait_for "$(move_state "$PART")" DONE
$CLIENT -q "
SELECT ($(move_state "$PART"));
SELECT 'dst', * FROM dst WHERE part_key = 4;
"

echo "case 4: a replica that has not merged the parts of the moving part"
# The second replica keeps the rows of the moving part in the two parts it was merged from.
$CLIENT -q "
SYSTEM STOP MERGES src;
SYSTEM STOP MERGES src_r2;
INSERT INTO src VALUES (5, 9, 900, 'a');
INSERT INTO src VALUES (5, 10, 1000, 'b');
SYSTEM SYNC REPLICA src_r2 LIGHTWEIGHT;
SYSTEM START MERGES src;
OPTIMIZE TABLE src PARTITION 5 FINAL SETTINGS alter_sync = 1;
SYSTEM STOP FETCHES dst;
"
PART=$(part_of 5)
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'"
wait_for "SELECT count() > 0 FROM system.replication_queue
    WHERE database = currentDatabase() AND table = 'dst' AND type = 'CLONE_PART_FROM_SHARD'" 1
$CLIENT -q "SELECT ($(move_state "$PART")), (SELECT count() FROM system.parts
    WHERE database = currentDatabase() AND table = 'src_r2' AND active AND partition_id = '5')"
$CLIENT -q "UPDATE src_r2 SET val = 999, tag = 'UPDATED' WHERE part_key = 5 AND id = 9" 2>&1 | $LOCKED

$CLIENT -q "SYSTEM START FETCHES dst"
wait_for "$(move_state "$PART")" DONE
$CLIENT -q "
SYSTEM START MERGES src_r2;
SELECT ($(move_state "$PART"));
SELECT 'dst', * FROM dst WHERE part_key = 5 ORDER BY id;
SYSTEM SYNC REPLICA src_r2;
SELECT 'src_r2', count() FROM src_r2 WHERE part_key = 5;
"

echo "case 5: a move that an interrupted cancel left unpinned"
$CLIENT -q "INSERT INTO src VALUES (6, 11, 1100, 'unpinned'); SYSTEM SYNC REPLICA src_r2;"
PART=$(part_of 6)
# src_r2 does not run the SYNC_PINNED_PART_UUIDS entry of SYNC_SOURCE, which holds the move before its checks.
$CLIENT -q "SYSTEM STOP REPLICATION QUEUES src_r2"
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'"
wait_for "SELECT count() > 0 FROM system.replication_queue
    WHERE database = currentDatabase() AND table = 'src_r2' AND type = 'SYNC_PINNED_PART_UUIDS'" 1
# A cancel that removed the pins but did not store CANCELLED leaves the move in SYNC_SOURCE without pins.
# This part's pin is the only one, so both pin lists are emptied.
$CLIENT -q "
SELECT ($(move_state "$PART")), (SELECT count() FROM system.zookeeper WHERE path IN ('$SRC', '$DST')
    AND name = 'pinned_part_uuids' AND position(value, (SELECT toString(uuid) FROM system.parts
        WHERE database = currentDatabase() AND table = 'src' AND name = '$PART')) > 0);
"
$ZK_WRITER -q "
INSERT INTO system.zookeeper (path, name, value)
    SELECT path, name, concat(substring(value, 1, position(value, '[')), substring(value, position(value, ']')))
    FROM system.zookeeper WHERE path IN ('$SRC', '$DST') AND name = 'pinned_part_uuids';
"
$CLIENT -q "SYSTEM START REPLICATION QUEUES src_r2"
wait_for "SELECT state IN ('DONE', 'CANCELLED') FROM system.part_moves_between_shards
    WHERE database = currentDatabase() AND table = 'src' AND part_name = '$PART'" 1
$CLIENT -q "
SELECT state, last_exception LIKE '%is not pinned anymore%' FROM system.part_moves_between_shards
    WHERE database = currentDatabase() AND table = 'src' AND part_name = '$PART';
SELECT 'src', * FROM src WHERE part_key = 6;
SELECT 'dst', count() FROM dst WHERE part_key = 6;
"

echo "case 6: a patch that only another replica has"
$CLIENT -q "INSERT INTO src VALUES (7, 12, 1200, 'remote'); SYSTEM SYNC REPLICA src_r2;"
PART=$(part_of 7)
# src, which runs the move, does not fetch the patch that src_r2 commits.
$CLIENT -q "SYSTEM STOP FETCHES src"
$CLIENT -q "UPDATE src_r2 SET val = 1212 WHERE part_key = 7"
$CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '$DST'" 2>/dev/null
wait_for "SELECT count() FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src'
    AND part_name = '$PART' AND state NOT IN ('DONE', 'CANCELLED')" 0
$CLIENT -q "
SELECT countIf(state != 'CANCELLED'), countIf(state = 'CANCELLED' AND last_exception NOT LIKE '%APPLY PATCHES%')
    FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src' AND part_name = '$PART';
SELECT 'dst', count() FROM dst WHERE part_key = 7;
SYSTEM START FETCHES src;
SYSTEM SYNC REPLICA src;
SELECT 'src', * FROM src WHERE part_key = 7;
"

$CLIENT -q "
DROP TABLE src SYNC;
DROP TABLE src_r2 SYNC;
DROP TABLE dst SYNC;
"
