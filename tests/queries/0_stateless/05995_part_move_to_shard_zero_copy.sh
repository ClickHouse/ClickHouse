#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: zero-copy replication and `MOVE PART TO SHARD` are not supported
# Tag no-fasttest: needs the `s3_no_cache` storage policy, and the move advances on a three second background poll.
# Tag no-replicated-database: the tables use explicit Keeper paths and replica names.
# Tag no-shared-merge-tree: SharedMergeTree does not move parts between shards.

# "MOVE PART ... TO SHARD" between two zero-copy tables completes and the destination keeps its data after the source
# is dropped, both for different shared ids and for equal shared ids with equal replica names.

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

SETTINGS="storage_policy = 's3_no_cache', allow_remote_fs_zero_copy_replication = 1,
    part_moves_between_shards_enable = 1, part_moves_between_shards_delay_seconds = 0, assign_part_uuids = 1"
MOVE_STATE="SELECT state FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src'"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE src (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src', 'r1') ORDER BY id SETTINGS $SETTINGS;
CREATE TABLE dst (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst', 'r1') ORDER BY id SETTINGS $SETTINGS;
INSERT INTO src VALUES (1);
"
PART=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active")

$CLICKHOUSE_CLIENT -q "ALTER TABLE src MOVE PART '$PART' TO SHARD '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst'"
wait_for "$MOVE_STATE" DONE

# Blobs of a dropped part may be removed in the background: wait for that before reading the destination.
$CLICKHOUSE_CLIENT -q "
$MOVE_STATE;
SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 'dst';
SELECT count() FROM src;
DROP TABLE src SYNC;
SYSTEM WAIT BLOBS CLEANUP 's3_no_cache';
SELECT id FROM dst;
DROP TABLE dst SYNC;
"

# Tables created ON CLUSTER in an Atomic database share the table UUID, hence the zero-copy shared id: copy the source's id.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE src_same_id (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src_same_id', 'r1') ORDER BY id SETTINGS $SETTINGS;
CREATE TABLE dst_same_id (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst_same_id', 'r1') ORDER BY id SETTINGS $SETTINGS;
INSERT INTO src_same_id VALUES (2);
"
SRC_ID=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.zookeeper WHERE path = '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src_same_id' AND name = 'table_shared_id'")
$CLICKHOUSE_CLIENT -q "
DETACH TABLE dst_same_id;
INSERT INTO system.zookeeper (name, path, value) VALUES ('table_shared_id', '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst_same_id', '$SRC_ID');
ATTACH TABLE dst_same_id;
SELECT count(DISTINCT value) FROM system.zookeeper
    WHERE path IN ('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src_same_id', '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst_same_id')
    AND name = 'table_shared_id';
"
PART=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'src_same_id' AND active")

$CLICKHOUSE_CLIENT -q "ALTER TABLE src_same_id MOVE PART '$PART' TO SHARD '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst_same_id'"
wait_for "SELECT state FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src_same_id'" DONE

$CLICKHOUSE_CLIENT -q "
SELECT state FROM system.part_moves_between_shards WHERE database = currentDatabase() AND table = 'src_same_id';
SELECT count() FROM src_same_id;
DROP TABLE src_same_id SYNC;
SYSTEM WAIT BLOBS CLEANUP 's3_no_cache';
SELECT id FROM dst_same_id;
DROP TABLE dst_same_id SYNC;
"
