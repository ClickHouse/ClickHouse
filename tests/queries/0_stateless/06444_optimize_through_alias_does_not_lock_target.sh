#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database
# no-parallel: waits on a server-wide failpoint, which `OPTIMIZE` of a concurrent test could hit.
# no-fasttest: needs failpoints, which are only available in a full build.
# no-replicated-database: atomic POPULATE is not supported there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The merges that `OPTIMIZE` waits for lock the table themselves. If `OPTIMIZE` through an `Alias` held a lock on the
# target, an exclusive lock requested in between would wait for `OPTIMIZE`, and the merges would wait for that lock.

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT optimize_query_pause_before_storage_call"' EXIT

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (p UInt8, x UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY x;
    CREATE TABLE a ENGINE = Alias('t');
    SYSTEM STOP MERGES t;
    INSERT INTO t SETTINGS async_insert = 0 VALUES (1, 1), (2, 2);
    INSERT INTO t SETTINGS async_insert = 0 VALUES (1, 3), (2, 4);
"

$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT optimize_query_pause_before_storage_call"
$CLICKHOUSE_CLIENT --query "OPTIMIZE TABLE a FINAL" &
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT optimize_query_pause_before_storage_call PAUSE"

# Atomic POPULATE takes the source table exclusively.
$CLICKHOUSE_CLIENT --lock_acquire_timeout 5 --materialized_views_populate_atomically 1 \
    --query "CREATE MATERIALIZED VIEW mv ENGINE = Memory POPULATE AS SELECT * FROM t" 2>&1 | grep -o -m1 "DEADLOCK_AVOIDED"

$CLICKHOUSE_CLIENT --query "SYSTEM START MERGES t"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT optimize_query_pause_before_storage_call"
wait

$CLICKHOUSE_CLIENT --query "
    SELECT 'parts', partition, count() FROM system.parts
    WHERE database = currentDatabase() AND table = 't' AND active GROUP BY partition ORDER BY partition;
    SELECT 'rows in mv', count() FROM mv;

    DROP TABLE mv, a, t;
"
