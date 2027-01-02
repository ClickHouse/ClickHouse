#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# Requires two explicitly named replicas and a physical part download.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e -o pipefail

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_fetch_r1 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_fetch_r2 SYNC"

echo 'A part fetched from another replica is written through to the filesystem cache'
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_fetch_r1 (x UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/{database}/t_fetch', 'r1') ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_fetch_r2 (x UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/{database}/t_fetch', 'r2') ORDER BY x
    SETTINGS disk = 'local_disk_cached_fetch', min_bytes_for_wide_part = 0"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES t_fetch_r1"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_fetch_r1 SELECT number, repeat('r', 40) FROM numbers(20000)"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA t_fetch_r2"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS part_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT sum(ProfileEvents['CachedWriteBufferCacheWriteBytes']) > 0
    FROM system.part_log
    WHERE database = currentDatabase() AND table = 't_fetch_r2'
      AND table_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_fetch_r2')
      AND event_type = 'DownloadPart' AND error = 0"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM t_fetch_r2"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_fetch_r1 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_fetch_r2 SYNC"
