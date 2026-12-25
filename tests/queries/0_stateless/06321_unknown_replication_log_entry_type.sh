#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: the test writes an entry to the replication log of `ReplicatedMergeTree`, and there is no replication log
# no-shared-merge-tree: the entry is a `ReplicatedMergeTree` log entry, which does not exist when the
#   engine is substituted.
# no-replicated-database: the entry is written by the table's literal ZooKeeper path, which a
#   `Replicated` database rewrites.

# A replica that pulls a log entry of a type it does not know (as a newer version could write) reports
# it in `system.replicas.last_queue_update_exception` and keeps the entry out of its queue.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

zk_path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_unknown_log_entry_type"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS t_unknown_log_entry_type SYNC;

CREATE TABLE t_unknown_log_entry_type (id UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_unknown_log_entry_type', 'r1') ORDER BY id;

INSERT INTO t_unknown_log_entry_type VALUES (1);
SYSTEM SYNC REPLICA t_unknown_log_entry_type;
"

# A well-formed entry without a body, of a type that this server does not know.
printf -v entry 'format version: 4\ncreate_time: 2026-01-01 00:00:00\nsource replica: r1\nblock_id: \nsync_pinned_part_uuids_v2\n\n'
${CLICKHOUSE_KEEPER_CLIENT} -q "create '$zk_path/log/log-' '$entry' PERSISTENT SEQUENTIAL"

for _ in {1..120}
do
    last_exception=$(${CLICKHOUSE_CLIENT} -q "
        SELECT last_queue_update_exception FROM system.replicas
        WHERE database = currentDatabase() AND table = 't_unknown_log_entry_type' FORMAT TSVRaw")
    if [[ "$last_exception" == *sync_pinned_part_uuids_v2* ]]; then
        break
    fi
    sleep 0.5
done

echo -n 'the replica names the unknown type: '
echo "$last_exception" | grep -c "Unknown ReplicatedMergeTreeLogEntry type: 'sync_pinned_part_uuids_v2'"
echo -n 'with an ordinary error code: '
echo "$last_exception" | grep -c 'UNKNOWN_FORMAT_VERSION'

${CLICKHOUSE_CLIENT} -q "
SELECT 'the entry is not in the queue', count() FROM system.replication_queue
WHERE database = currentDatabase() AND table = 't_unknown_log_entry_type';
SELECT 'the table still answers', count() FROM t_unknown_log_entry_type;

DROP TABLE t_unknown_log_entry_type SYNC;
"
