#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-shared-merge-tree, no-ordinary-database
# no-parallel: the fail point is global, and another test that removes or merges parts written in a transaction could hit it.
# no-fasttest: tests that arm a fail point must not run in the fast test, where they would run alone.
# no-shared-merge-tree: the fail point is on the path of `StorageMergeTree`.
# no-ordinary-database: the parts are written in a transaction.

# `MOVE PARTITION TO TABLE` without a transaction removes the parts of the source by writing their removal part by part,
# and a removal that is written is not taken back. If that stops in the middle, the statement returns an exception, and
# the rows of the parts that are already removed must stay in the destination. Otherwise the copy in the destination is
# rolled back, and after the tables are loaded again these rows are in neither table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS src;
    DROP TABLE IF EXISTS dst;
    CREATE TABLE src (n Int64) ENGINE = MergeTree ORDER BY n SETTINGS old_parts_lifetime = 3600;
    CREATE TABLE dst (n Int64) ENGINE = MergeTree ORDER BY n;
    SYSTEM STOP MERGES src;
    SYSTEM STOP MERGES dst;
"

# The parts are written in a transaction: such parts keep their version on disk, so their removal is written there too,
# and the fail point is only for such parts (the merges of the system tables would take it otherwise).
# An asynchronous insert is refused in a transaction.
$CLICKHOUSE_CLIENT -q "
    SET async_insert = 0;
    BEGIN TRANSACTION;
    INSERT INTO src SELECT 1;
    COMMIT;
    BEGIN TRANSACTION;
    INSERT INTO src SELECT 2;
    COMMIT;
"

# The fail point is `ONCE`, but disarm it on every exit path in case `MOVE PARTITION` did not reach it.
trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT mt_throw_in_the_middle_of_storing_removal_of_parts" ||:' EXIT

# Writes the removal of one of the two parts of `src`, then throws.
$CLICKHOUSE_CLIENT -q "
    SYSTEM ENABLE FAILPOINT mt_throw_in_the_middle_of_storing_removal_of_parts;
    ALTER TABLE src MOVE PARTITION tuple() TO TABLE dst; -- { serverError FAULT_INJECTED }
"

$CLICKHOUSE_CLIENT -q "SELECT 'destination', count(), sum(n) FROM dst"

# Parts that were rolled back stay on disk until the cleanup removes them, and they would be loaded again below.
# Wait until the destination has no such parts, so that what is loaded is what the statement has left.
while clickhouse_test_time_left; do
    [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'dst' AND NOT active") == 0 ]] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "
    DETACH TABLE src SYNC;
    ATTACH TABLE src;
    DETACH TABLE dst SYNC;
    ATTACH TABLE dst;
    SELECT 'destination after the tables are loaded again', count(), sum(n) FROM dst;
    SELECT 'rows in neither table', count() FROM numbers(1, 2) WHERE number NOT IN (SELECT n FROM src) AND number NOT IN (SELECT n FROM dst);
    DROP TABLE src;
    DROP TABLE dst;
"
