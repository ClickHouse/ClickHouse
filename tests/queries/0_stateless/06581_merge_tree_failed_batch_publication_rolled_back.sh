#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-shared-merge-tree
# no-parallel: the fail points are global, and an `ATTACH` or `REPLACE PARTITION` of another test could hit them.
# no-fasttest: tests that arm a fail point must not run in the fast test, where they would run alone.
# no-shared-merge-tree: the fail points are in the transaction of `MergeTreeData` used by `StorageMergeTree`.

# `ATTACH PARTITION` and `REPLACE PARTITION` of an ordinary `MergeTree` table publish their parts one rename at a
# time. When the batch fails after a part has been published (in the middle of the renames or before the commit),
# the published parts must be renamed back: for `ATTACH`, into `detached/`, so the inputs of the command are
# preserved, and for `REPLACE`, to temporary directories, so the rejected clones do not reappear after a reload.
# Both commands must then succeed when retried.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The fail points are `ONCE`, but disarm them on every exit path in case a command did not reach them.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_throw_in_the_middle_of_publishing_parts; SYSTEM DISABLE FAILPOINT mt_throw_before_commit_of_published_parts" ||:' EXIT

function check_state()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT 'active', groupArray(n) FROM (SELECT n FROM $1 ORDER BY n);
        SELECT 'detached', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = '$1';
        DETACH TABLE $1;
        ATTACH TABLE $1;
        SELECT 'after reload', groupArray(n) FROM (SELECT n FROM $1 ORDER BY n);
        SELECT 'detached after reload', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = '$1';
    "
}

for failpoint in mt_throw_in_the_middle_of_publishing_parts mt_throw_before_commit_of_published_parts
do
    echo "--- ATTACH PARTITION, $failpoint"
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS t_attach;
        CREATE TABLE t_attach (n Int64) ENGINE = MergeTree ORDER BY n;
        SYSTEM STOP MERGES t_attach;
        INSERT INTO t_attach VALUES (1);
        INSERT INTO t_attach VALUES (2);
        ALTER TABLE t_attach DETACH PARTITION tuple();
        SYSTEM ENABLE FAILPOINT $failpoint;
        ALTER TABLE t_attach ATTACH PARTITION tuple(); -- { serverError FAULT_INJECTED }
    "
    check_state t_attach
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_attach ATTACH PARTITION tuple()"
    check_state t_attach

    echo "--- REPLACE PARTITION, $failpoint"
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS t_src;
        DROP TABLE IF EXISTS t_dst;
        CREATE TABLE t_src (n Int64) ENGINE = MergeTree ORDER BY n;
        CREATE TABLE t_dst (n Int64) ENGINE = MergeTree ORDER BY n;
        SYSTEM STOP MERGES t_src;
        SYSTEM STOP MERGES t_dst;
        INSERT INTO t_src VALUES (10);
        INSERT INTO t_src VALUES (20);
        INSERT INTO t_dst VALUES (1);
        SYSTEM ENABLE FAILPOINT $failpoint;
        ALTER TABLE t_dst REPLACE PARTITION tuple() FROM t_src; -- { serverError FAULT_INJECTED }
    "
    check_state t_dst
    $CLICKHOUSE_CLIENT -q "ALTER TABLE t_dst REPLACE PARTITION tuple() FROM t_src"
    check_state t_dst
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE t_attach;
    DROP TABLE t_src;
    DROP TABLE t_dst;
"
