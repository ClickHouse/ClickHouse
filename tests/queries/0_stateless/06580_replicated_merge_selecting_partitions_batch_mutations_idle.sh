#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree

# With `replicated_merge_selecting_partitions_batch_size`, the merge selecting task examines the batches of a pass right away.
# The search for parts to mutate is table-wide and reads from Keeper; it must not be repeated for every batch of the pass.
# A table retaining a finished mutation (`finished_mutations_to_keep`) always enters this search, even when it is idle.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ZK_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t_rr_batch_mut_idle"

${CLICKHOUSE_CLIENT} -m -q "
DROP TABLE IF EXISTS t_rr_batch_mut_idle SYNC;

CREATE TABLE t_rr_batch_mut_idle (p UInt64, x UInt64)
ENGINE = ReplicatedMergeTree('${ZK_PATH}', 'r1')
PARTITION BY p ORDER BY p
SETTINGS replicated_merge_selecting_partitions_batch_size = 1,
         merge_selecting_sleep_ms = 1000,
         max_merge_selecting_sleep_ms = 1000;

-- 200 partitions with a single part each: nothing to merge.
INSERT INTO t_rr_batch_mut_idle SELECT number, 0 FROM numbers(200) SETTINGS max_partitions_per_insert_block = 0;

ALTER TABLE t_rr_batch_mut_idle UPDATE x = 1 IN PARTITION 0 WHERE 1 SETTINGS mutations_sync = 2;

SELECT is_done, parts_to_do FROM system.mutations WHERE database = currentDatabase() AND table = 't_rr_batch_mut_idle';
"

start=$(${CLICKHOUSE_CLIENT} -q "SELECT now64(6)")
sleep 4
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS zookeeper_log"

# About 5 requests per pass and one pass per second are expected; repeating the search for every batch makes about 1000 requests per pass.
${CLICKHOUSE_CLIENT} -q "
SELECT if(count() < 300, 'OK', 'Too many Keeper requests: ' || toString(count()))
FROM system.zookeeper_log
WHERE type = 'Request' AND event_time >= '${start}' AND event_time < '${start}'::DateTime64(6) + INTERVAL 4 SECOND
    AND startsWith(path, '${ZK_PATH}/')"

${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(x) FROM t_rr_batch_mut_idle"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_rr_batch_mut_idle SYNC"
