#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-random-detach
# no-shared-merge-tree: the part's node under `replicas/<r>/parts/` that the test removes by hand
#   is a `ReplicatedMergeTree` structure, and the entry it then watches is a `ReplicatedMergeTree`
#   queue entry; neither exists when the engine is substituted.
# no-replicated-database: the nodes are edited by the table's literal ZooKeeper path, which a
#   `Replicated` database rewrites.
# Tag no-random-detach: the test removes the ZooKeeper node of the merged part of `t_merge_missing_znode_r2` by hand;
#   a reattached replica takes that part as unexpected and makes its source parts active again: `and still active 2`,
#   not 1

# The companion of `05229_fetch_entry_for_local_part_missing_in_zookeeper` for the merge and mutation
# entries, which never reach `executeLogEntry`: `MergeFromLogEntryTask` and `MutateFromLogEntryTask`
# check the same "the part is here but its node is not" state in
# `ReplicatedMergeMutateTaskBase::checkExistingPart`. The entry has to wait for the part check thread
# there as well instead of producing the part again and throwing `DUPLICATE_DATA_PART` for the copy
# that is already there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

zk_path="/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_merge_missing_znode"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS t_merge_missing_znode_r1 SYNC;
DROP TABLE IF EXISTS t_merge_missing_znode_r2 SYNC;

CREATE TABLE t_merge_missing_znode_r1 (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_merge_missing_znode', 'r1') ORDER BY id;

CREATE TABLE t_merge_missing_znode_r2 (id UInt64, v UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t_merge_missing_znode', 'r2') ORDER BY id;

INSERT INTO t_merge_missing_znode_r1 SELECT number, number FROM numbers(50);
INSERT INTO t_merge_missing_znode_r1 SELECT number + 50, number + 50 FROM numbers(50);
OPTIMIZE TABLE t_merge_missing_znode_r1 FINAL;
SYSTEM SYNC REPLICA t_merge_missing_znode_r2;
"

read -r part_name partition_id min_block max_block level part_type part_storage_type <<< "$(${CLICKHOUSE_CLIENT} -q "
    SELECT any(name), any(partition_id), any(min_block_number), any(max_block_number), any(level),
        any(part_type), any(part_storage_type)
    FROM system.parts
    WHERE database = currentDatabase() AND table = 't_merge_missing_znode_r2' AND active
    HAVING count() = 1 AND sum(rows) = 100")"

# The nodes below are written by hand, so the state built above is checked first: a replica that
# pulls a log entry naming no part, or a part intersecting its own, terminates the server.
if [[ "$part_name" != "${partition_id}_${min_block}_${max_block}_${level}" ]] || (( level < 1 )); then
    echo "the setup did not leave the merged part on r2"
    exit 1
fi

# The parts the merged part was made from, as replication names them: when a restart brings back
# outdated parts, each one is then either a source of the entry or contains the merged part.
if (( level == 1 )); then
    source_parts="${partition_id}_${min_block}_${min_block}_0
${partition_id}_${max_block}_${max_block}_0"
else
    source_parts="${partition_id}_${min_block}_${max_block}_$((level - 1))"
fi

# `MergeFromLogEntryTask` names its logger after the table's UUID, not after `<database>.<table>`.
table_uuid=$(${CLICKHOUSE_CLIENT} -q "
    SELECT uuid FROM system.tables
    WHERE database = currentDatabase() AND name = 't_merge_missing_znode_r2'")

# The self-inconsistent state: the merged part stays in the working set, its node in ZooKeeper is gone.
${CLICKHOUSE_KEEPER_CLIENT} -q "rm '$zk_path/replicas/r2/parts/$part_name'"
echo -n 'the node of the local part is gone: '
${CLICKHOUSE_KEEPER_CLIENT} -q "ls '$zk_path/replicas/r2/parts'" | grep -c "$part_name"

# A merge entry producing the part the replica already holds, written by hand because this state is
# not reachable through SQL. The entry names the format of the part, which decides the format of a
# part merged from it.
${CLICKHOUSE_KEEPER_CLIENT} -q "create '$zk_path/log/log-' 'format version: 4
create_time: 2026-01-01 00:00:00
source replica: r1
block_id: 
merge
$source_parts
into
$part_name
deduplicate: 0
part_type: $part_type
storage_type: $part_storage_type
' PERSISTENT SEQUENTIAL"

# The task names the state and waits for the part check thread instead of merging or fetching the
# part again. (The part check thread leaves a part younger than five minutes alone, so this does not
# wait for the whole reconciliation - what matters here is that the entry stops producing the part.)
found=0
for _ in {1..120}
do
    found=$(${CLICKHOUSE_CLIENT} -q "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() FROM system.text_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND logger_name = '${table_uuid}::${part_name} (MergeFromLogEntryTask)'
          AND message LIKE '%exists locally but has no node in ZooKeeper%'")
    if [[ "$found" != "0" ]]; then
        break
    fi
    sleep 0.5
done

echo -n 'the merge entry names the state instead of producing the part: '
[[ "$found" != "0" ]] && echo 1 || echo 0

echo -n 'and it does not report a duplicate part: '
${CLICKHOUSE_CLIENT} -q "
    SELECT countIf(last_exception LIKE '%DUPLICATE_DATA_PART%') FROM system.replication_queue
    WHERE database = currentDatabase() AND table = 't_merge_missing_znode_r2'"

${CLICKHOUSE_CLIENT} -q "
SELECT 'the part is still there', count(), sum(v) FROM t_merge_missing_znode_r2;
SELECT 'and still active', count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_merge_missing_znode_r2' AND active;

DROP TABLE t_merge_missing_znode_r2 SYNC;
DROP TABLE t_merge_missing_znode_r1 SYNC;
"
