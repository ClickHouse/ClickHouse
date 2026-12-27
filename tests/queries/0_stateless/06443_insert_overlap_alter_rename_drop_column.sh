#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-ordinary-database
# no-parallel: uses a server-wide pauseable failpoint.
# no-fasttest, no-ordinary-database: for UNIQUE KEY.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FP=mt_insert_pause_before_commit
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"' EXIT

# Runs the second query while the part of the first one is written but not committed.
function overlap()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FP"
    $CLICKHOUSE_CLIENT --async_insert 0 --optimize_on_insert 1 -q "$1" &
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FP PAUSE"
    $CLICKHOUSE_CLIENT --alter_sync 2 -q "$2"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FP"
    wait $!
}

function check()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT '$1', * FROM t ORDER BY ALL;
        OPTIMIZE TABLE t FINAL;
        SELECT '$1 merged', * FROM t ORDER BY ALL;
        DROP TABLE t;
    "
}

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (p UInt8, id UInt64, b String) ENGINE = MergeTree PARTITION BY p ORDER BY id; INSERT INTO t VALUES (1, 1, 'old')"
overlap "INSERT INTO t VALUES (1, 2, 'new'), (2, 3, 'new')" "ALTER TABLE t RENAME COLUMN b TO c"
check rename

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (id UInt64, b String) ENGINE = MergeTree ORDER BY id; INSERT INTO t VALUES (1, 'old')"
overlap "INSERT INTO t VALUES (2, 'new')" "ALTER TABLE t DROP COLUMN b; ALTER TABLE t ADD COLUMN b String DEFAULT 'default'"
check drop

# The name of a renamed column is reused by a column that is dropped later.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t (id UInt64, b String) ENGINE = MergeTree ORDER BY id; INSERT INTO t VALUES (1, '10')"
overlap "INSERT INTO t VALUES (2, '20')" "
    ALTER TABLE t RENAME COLUMN b TO c;
    ALTER TABLE t ADD COLUMN b UInt8;
    ALTER TABLE t ADD COLUMN d UInt8;
    ALTER TABLE t DROP COLUMN d;
    ALTER TABLE t RENAME COLUMN c TO d;
    ALTER TABLE t MODIFY COLUMN d UInt32"
check chain

$CLICKHOUSE_CLIENT -q "CREATE TABLE t (id UInt64, n Nested(a UInt8, b String), v UInt64) ENGINE = SummingMergeTree ORDER BY id + 1; INSERT INTO t VALUES (1, [1], ['old'], 1)"
overlap "INSERT INTO t VALUES (2, [2, 3], ['x', 'y'], 1), (2, [2, 3], ['x', 'y'], 1)" "ALTER TABLE t RENAME COLUMN n.a TO n.c; ALTER TABLE t DROP COLUMN n.b; ALTER TABLE t RENAME COLUMN v TO w"
check nested

# The rows left after the deduplication of an async insert come from the original block.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t (id UInt64, b String) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 100; INSERT INTO t SETTINGS insert_deduplication_token = 'x' VALUES (1, 'old')"
overlap "INSERT INTO t SETTINGS insert_deduplication_token = 'x' VALUES (1, 'duplicate')" "ALTER TABLE t RENAME COLUMN b TO c"
check dedup

$CLICKHOUSE_CLIENT --allow_experimental_unique_key 1 -q "CREATE TABLE t (id UInt64, b String) ENGINE = MergeTree ORDER BY id UNIQUE KEY id; INSERT INTO t VALUES (1, 'old'), (2, 'old')"
overlap "INSERT INTO t VALUES (2, 'new'), (3, 'new')" "ALTER TABLE t RENAME COLUMN b TO c"
check unique_key
