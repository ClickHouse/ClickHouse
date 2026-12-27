#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# no-shared-merge-tree: the entry is a `ReplicatedMergeTree` log entry, which does not exist when the
#   engine is substituted.
# no-replicated-database: the entry is written by the table's literal ZooKeeper path, which a
#   `Replicated` database rewrites.
# no-simple-replicated-merge-tree: `SimpleReplicatedMergeTree` has no replication log.

# An `alter` log entry stores the new columns and metadata as strings with a declared size. A replica
# that pulls an entry which declares more bytes than it has reports that in
# `system.replicas.last_queue_update_exception`, and does not allocate the declared size.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function check_entry()
{
    local table=$1 columns_size=$2 metadata_size=$3 refused_size=$4
    local zk_path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table"
    local entry last_exception

    ${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS $table SYNC;

    CREATE TABLE $table (id UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$table', 'r1') ORDER BY id;

    INSERT INTO $table VALUES (1);
    SYSTEM SYNC REPLICA $table;
    "

    printf -v entry 'format version: 4\ncreate_time: 2026-01-01 00:00:00\nsource replica: r1\nblock_id: \nalter\nalter_version\n1\nhave_mutation\n0\ncolumns_str_size:\n%s\nabc\nmetadata_str_size:\n%s\nabc\n' "$columns_size" "$metadata_size"
    ${CLICKHOUSE_KEEPER_CLIENT} -q "create '$zk_path/log/log-' '$entry' PERSISTENT SEQUENTIAL"

    for _ in {1..120}
    do
        last_exception=$(${CLICKHOUSE_CLIENT} -q "
            SELECT last_queue_update_exception FROM system.replicas
            WHERE database = currentDatabase() AND table = '$table' FORMAT TSVRaw")
        if [[ "$last_exception" == *"Bytes expected: $refused_size"* ]]; then
            break
        fi
        sleep 0.5
    done

    echo "$table"
    echo -n 'the replica names the declared size: '
    echo "$last_exception" | grep -c "Bytes expected: $refused_size"
    echo -n 'with an ordinary error code: '
    echo "$last_exception" | grep -c 'CANNOT_READ_ALL_DATA'

    ${CLICKHOUSE_CLIENT} -q "
    SELECT 'the entry is not in the queue', count() FROM system.replication_queue
    WHERE database = currentDatabase() AND table = '$table';
    SELECT 'the table still answers', count() FROM $table;

    DROP TABLE $table SYNC;
    "
}

# The declared sizes differ, so the message tells which of the two strings was refused.
check_entry t_log_entry_columns_size 8498291204084560184 3 8498291204084560184
check_entry t_log_entry_metadata_size 3 8498291204084560185 8498291204084560185
