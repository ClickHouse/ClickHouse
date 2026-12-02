#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: needs the `s3_no_cache` storage policy, and the move advances on a three second background poll.
# Tag no-replicated-database: the tables use explicit Keeper paths and replica names.
# Tag no-shared-merge-tree: SharedMergeTree does not move parts between shards.

# "MOVE PART ... TO SHARD" between two tables with zero-copy replication completes, and the destination
# keeps its data after the source table and its blobs are dropped.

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

$CLICKHOUSE_CLIENT -q "
$MOVE_STATE;
SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 'dst';
SELECT count() FROM src;
DROP TABLE src SYNC;
SELECT id FROM dst;
DROP TABLE dst SYNC;
"
