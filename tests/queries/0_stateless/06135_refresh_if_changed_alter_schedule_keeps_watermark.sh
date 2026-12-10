#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# Refreshable MVs with non-replicated inner tables are refused on a Replicated database.
# An `ALTER TABLE ... MODIFY REFRESH` that changes only the schedule, the randomization or the refresh
# settings does not change what a refresh reads and produces, so it must keep the `REFRESH ... IF CHANGED`
# watermark: otherwise the next scheduled refresh of an `APPEND` view appends a duplicate of unchanged rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS mv SYNC;
    DROP TABLE IF EXISTS src SYNC;
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO src VALUES (1);
    -- APPEND mode: every refresh that actually runs appends one row to the view.
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 SECOND IF CHANGED APPEND
        ENGINE = MergeTree ORDER BY cnt AS SELECT count() AS cnt FROM src;
"

# Wait for the first refresh (it always runs, since there is no previous state to compare to).
for _ in {1..120}
do
    n=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM mv")
    [ "$n" -ge 1 ] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE mv MODIFY REFRESH EVERY 1 SECOND IF CHANGED RANDOMIZE FOR 0 SECOND SETTINGS refresh_retries = 3 APPEND;
"

# The source is unchanged, so the next scheduled refreshes must be skipped: the row count stays put.
sleep 3
n2=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM mv")
[ "$n2" = "1" ] && echo "unchanged stays one after schedule change: yes" || echo "unchanged stays one after schedule change: no ($n2)"

# A real source change still triggers a refresh.
$CLICKHOUSE_CLIENT -q "INSERT INTO src VALUES (2)"
for _ in {1..120}
do
    n3=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM mv")
    [ "$n3" -ge 2 ] && break
    sleep 0.5
done
[ "$n3" -ge 2 ] && echo "changed triggers refresh: yes" || echo "changed triggers refresh: no ($n3)"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mv SYNC;
    DROP TABLE src SYNC;
"
