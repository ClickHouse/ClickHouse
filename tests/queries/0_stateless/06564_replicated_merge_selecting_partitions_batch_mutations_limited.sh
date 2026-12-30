#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree

# With `replicated_merge_selecting_partitions_batch_size`, batches of partitions without merge candidates
# must not delay the next batch even when assigning mutations is limited (here `max_replicated_mutations_in_queue = 0`):
# the limit applies to mutations only, so a mergeable partition placed after many cold single-part partitions is merged promptly.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -m -q "
DROP TABLE IF EXISTS t_rr_batch_mut_limited SYNC;

CREATE TABLE t_rr_batch_mut_limited (p UInt64, x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rr_batch_mut_limited', 'r1')
PARTITION BY p ORDER BY x
SETTINGS replicated_merge_selecting_partitions_batch_size = 1,
         max_replicated_mutations_in_queue = 0,
         max_bytes_to_merge_at_max_space_in_pool = 0,
         merge_selecting_sleep_ms = 1000,
         max_merge_selecting_sleep_ms = 2000;

-- 60 cold partitions with a single part each; they sort before partition '999' in the round-robin ring.
INSERT INTO t_rr_batch_mut_limited SELECT number, 0 FROM numbers(60);
"

for i in 1 2 3 4 5 6; do
    ${CLICKHOUSE_CLIENT} -q "INSERT INTO t_rr_batch_mut_limited VALUES (999, $i)"
done

${CLICKHOUSE_CLIENT} -q "ALTER TABLE t_rr_batch_mut_limited MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 161061273600"

# With the retry delay of the `Limited` status applied per batch, reaching partition '999' takes at least 60 seconds.
for _ in {1..40}; do
    cnt=$(${CLICKHOUSE_CLIENT} -q "
        SELECT count() FROM system.parts
        WHERE database = currentDatabase() AND table = 't_rr_batch_mut_limited' AND active AND partition_id = '999'")
    [ "$cnt" -lt 6 ] && break
    sleep 0.5
done

${CLICKHOUSE_CLIENT} -q "
SELECT count() < 6 FROM system.parts
WHERE database = currentDatabase() AND table = 't_rr_batch_mut_limited' AND active AND partition_id = '999'"

${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(x) FROM t_rr_batch_mut_limited"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_rr_batch_mut_limited SYNC"
