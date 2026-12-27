#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# A fresh replica queues `ATTACH_PART` entries to reuse seeded detached parts. Without a seed it falls back
# to a fetch, which must still obey `replicated_fetches_min_part_level`, as `GET_PART` does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS level_src SYNC;
    DROP TABLE IF EXISTS level_dst SYNC;
    CREATE TABLE level_src (x UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/level', 'src') ORDER BY x;
    SYSTEM STOP MERGES level_src;
    INSERT INTO level_src VALUES (42);
    CREATE TABLE level_dst (x UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/level', 'dst') ORDER BY x
    SETTINGS replicated_fetches_min_part_level = 1, replicated_fetches_min_part_level_timeout_seconds = 0,
        max_postpone_time_for_failed_replicated_tasks_ms = 0;
"

postponed=0
for _ in $(seq 1 600); do
    postponed=$(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.replication_queue
        WHERE database = currentDatabase() AND table = 'level_dst' AND type = 'ATTACH_PART'
            AND last_exception LIKE '%replicated_fetches_min_part_level%'")
    if [[ "$postponed" == 1 ]]; then
        break
    fi
    sleep 0.1
done
echo "postponed $postponed"

${CLICKHOUSE_CLIENT} --query "
    SELECT 'rows', count() FROM level_dst;
    SELECT 'fetched', count() FROM system.parts WHERE database = currentDatabase() AND table = 'level_dst';
    DROP TABLE level_dst SYNC;
    DROP TABLE level_src SYNC;
"
