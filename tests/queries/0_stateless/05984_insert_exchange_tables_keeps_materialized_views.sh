#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database, no-random-detach
# no-ordinary-database: EXCHANGE TABLES needs an Atomic database.
# no-replicated-database: the refreshable views are not replicated, but their tables would be.
# Tag no-random-detach: the test runs queries on the same tables from several clients at once, and a query does not
#   find a table while the query of another client has it detached

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# An INSERT racing EXCHANGE TABLES on its destination must fire the views of the name it addressed.
# async_insert = 0: an INSERT SELECT that finds no views may take the async queue route instead.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE tgt AS src;
    CREATE TABLE dst AS src;
    CREATE TABLE feed AS src;
    INSERT INTO feed SETTINGS async_insert = 0 VALUES (1);
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT id FROM src;"

# The INSERT SELECT resolves and locks `src`, then sleeps while it takes the snapshot of `feed`.
qid="${CLICKHOUSE_DATABASE}_insert_select_${RANDOM}${RANDOM}"
$CLICKHOUSE_CLIENT --query_id "$qid" --async_insert 0 --merge_tree_storage_snapshot_sleep_ms 3000 \
    -q "INSERT INTO src SELECT id FROM feed" &
insert_pid=$!
while kill -0 "$insert_pid" 2>/dev/null \
    && [[ $($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['RWLockAcquiredReadLocks'] > 0 FROM system.processes WHERE query_id = '$qid'") != 1 ]]
do
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES src AND tgt"
wait "$insert_pid"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM dst), (SELECT count() FROM tgt), (SELECT count() FROM src)"

# Plain inserts against repeated exchanges: an insert whose table is exchanged before it is fetched fails
# with TABLE_UUID_MISMATCH; every other one lands in one of the two tables and reaches `mv2` once.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src2 (id UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE tgt2 AS src2;
    CREATE TABLE dst2 AS src2;
    CREATE MATERIALIZED VIEW mv2 TO dst2 AS SELECT id FROM src2;"
(for i in $(seq 1 30); do echo "INSERT INTO src2 VALUES ($i);"; done) \
    | $CLICKHOUSE_CLIENT --async_insert 0 --ignore-error 2>&1 | grep -o 'Code: [0-9]*' | grep -v 'Code: 741' &
inserts_pid=$!
while kill -0 "$inserts_pid" 2>/dev/null; do
    (for _ in $(seq 1 100); do echo "EXCHANGE TABLES src2 AND tgt2;"; done) | $CLICKHOUSE_CLIENT
done
wait
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM dst2) = (SELECT count() FROM src2) + (SELECT count() FROM tgt2), (SELECT count() FROM dst2) > 0"

# Refreshable views: one appending into the source of `mv`, one reading it after an exchange.
$CLICKHOUSE_CLIENT -q "
    CREATE MATERIALIZED VIEW rmv_append REFRESH EVERY 1 YEAR APPEND TO src EMPTY AS SELECT 1000 + number AS id FROM numbers(3);
    SYSTEM REFRESH VIEW rmv_append;
    SYSTEM WAIT VIEW rmv_append;
    SELECT count() FROM dst WHERE id >= 1000;
    CREATE MATERIALIZED VIEW rmv_read REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT count() AS c FROM src;
    EXCHANGE TABLES src AND tgt;
    SYSTEM REFRESH VIEW rmv_read;
    SYSTEM WAIT VIEW rmv_read;
    SELECT c = (SELECT count() FROM src) FROM rmv_read;"
