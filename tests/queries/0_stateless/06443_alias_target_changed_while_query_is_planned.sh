#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-parallel-replicas
# no-parallel, no-fasttest: the failpoint pauses the first read through any `Alias` on the server.
# no-parallel-replicas: the other replicas look every table up by name themselves, and find the changed one.

# A query finds the target of an `Alias` once, when it is analyzed, and reads that table to the end, no matter what
# happens to the name of the target in the meantime. All results below are the ones of the table before the change.
# An `INSERT` writes to the table that it was analyzed with in the same way. An asynchronous one is analyzed again when it is flushed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=alias_read_pause_before_target_lookup
user=user_06443_$CLICKHOUSE_DATABASE

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
    SYSTEM DISABLE FAILPOINT $FAILPOINT;
    DROP ROW POLICY IF EXISTS policy_06443 ON a_filtered, numbers_filtered, ids;
    DROP USER IF EXISTS $user;
    DROP TABLE IF EXISTS mv_inserted, buffer_inserted, a_inserted, inserted, other_inserted;
    DROP TABLE IF EXISTS mv, mv_source, buffer, a_strings, a_altered, a_recreated, a_sharded, a_numbers, a_filtered, a_target_filtered, a_replacing, a_ids, a_outer, a_gate;
    DROP TABLE IF EXISTS strings, fixed_strings, other_strings, altered, recreated, local, sharded, merge_tree, numbers, numbers_filtered, log, other_numbers, replacing, ids, gate;
    "
}
trap cleanup EXIT

# Runs the query $1 (with $CLICKHOUSE_CLIENT_OF_QUERY if it is set), and the statements $2 after the query was planned and before the first `Alias` in it is read.
function change_during()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT"
    ${CLICKHOUSE_CLIENT_OF_QUERY:-$CLICKHOUSE_CLIENT} -q "$1" 2>&1 &
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE" || echo "The query did not reach the failpoint"
    $CLICKHOUSE_CLIENT -q "$2"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
    wait
}

# The same for an exchange of the tables $2 and $3, which is undone after the query.
function exchange_during()
{
    change_during "$1" "EXCHANGE TABLES $2 AND $3"
    $CLICKHOUSE_CLIENT -q "EXCHANGE TABLES $2 AND $3"
}

# `a_outer` is created before its target, because an `Alias` of an existing `Alias` is not allowed.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE strings (x String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE fixed_strings (x FixedString(16)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE other_strings (x String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO strings SELECT 'a string';
INSERT INTO fixed_strings SELECT 'a fixed string';
INSERT INTO other_strings SELECT 'another string';
CREATE TABLE a_outer ENGINE = Alias('a_strings');
CREATE TABLE a_strings ENGINE = Alias('strings');

CREATE TABLE altered (x String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO altered SELECT 'before the ALTER';
CREATE TABLE a_altered ENGINE = Alias('altered');

CREATE TABLE recreated (x String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO recreated SELECT 'before the DROP';
CREATE TABLE a_recreated ENGINE = Alias('recreated');

CREATE TABLE local (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE sharded (x UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), local);
CREATE TABLE merge_tree (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO local SELECT number FROM numbers(10);
INSERT INTO merge_tree SELECT number FROM numbers(20);
CREATE TABLE a_sharded ENGINE = Alias('sharded');

CREATE TABLE numbers (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE numbers_filtered (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE log (x UInt64) ENGINE = Log;
CREATE TABLE other_numbers (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO numbers SELECT number FROM numbers(10);
INSERT INTO numbers_filtered SELECT number FROM numbers(10);
INSERT INTO log SELECT number + 1 FROM numbers(20);
INSERT INTO other_numbers SELECT number + 1 FROM numbers(20);
CREATE TABLE a_numbers ENGINE = Alias('numbers');
CREATE TABLE a_filtered ENGINE = Alias('numbers');
CREATE TABLE a_target_filtered ENGINE = Alias('numbers_filtered');
CREATE ROW POLICY policy_06443 ON a_filtered USING x < 3 TO ALL;
CREATE ROW POLICY policy_06443 ON numbers_filtered USING x < 3 TO ALL;

CREATE TABLE replacing (x UInt64) ENGINE = ReplacingMergeTree ORDER BY x;
INSERT INTO replacing VALUES (1);
INSERT INTO replacing VALUES (1);
CREATE TABLE a_replacing ENGINE = Alias('replacing');

CREATE TABLE ids (x UInt64) ENGINE = Set;
INSERT INTO ids VALUES (3);
CREATE TABLE a_ids ENGINE = Alias('ids');

CREATE TABLE gate (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO gate VALUES (100);
CREATE TABLE a_gate ENGINE = Alias('gate');

CREATE TABLE buffer (x String) ENGINE = Buffer(currentDatabase(), a_strings, 1, 100, 100, 1000, 1000, 100000, 100000);
CREATE TABLE mv_source (x String) ENGINE = Null;
CREATE MATERIALIZED VIEW mv TO a_strings (x String) AS SELECT x FROM mv_source;

CREATE USER $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.a_gate TO $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.gate TO $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.numbers TO $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.a_ids TO $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.ids TO $user;
"

echo "String to FixedString"
change_during "SELECT anyLast(x) FROM a_strings" "EXCHANGE TABLES strings AND fixed_strings"
echo "The next query reads the new table"
$CLICKHOUSE_CLIENT -q "SELECT toTypeName(anyLast(x)), anyLast(x) = 'a fixed string' FROM a_strings"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES strings AND fixed_strings"

echo "The same column types"
exchange_during "SELECT anyLast(x) FROM a_strings" strings other_strings

echo "ALTER of a column that the query reads"
change_during "SELECT anyLast(x) FROM a_altered SETTINGS enable_shared_storage_snapshot_in_query = 0" "ALTER TABLE altered MODIFY COLUMN x FixedString(16)"

echo "DROP and CREATE"
# `DROP` must not wait for the paused query.
change_during "SELECT anyLast(x) FROM a_recreated" "
SET database_atomic_wait_for_drop_and_detach_synchronously = 0;
DROP TABLE recreated;
CREATE TABLE recreated (x FixedString(16)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO recreated SELECT 'after the DROP';
"

echo "Distributed to MergeTree"
change_during "SELECT sum(x) FROM a_sharded" "EXCHANGE TABLES sharded AND merge_tree"
echo "MergeTree to Distributed"
change_during "SELECT sum(x) FROM a_sharded" "EXCHANGE TABLES sharded AND merge_tree"

echo "MergeTree to Log: a row policy on the alias, PREWHERE, FINAL"
exchange_during "SELECT count() FROM a_filtered" numbers log
exchange_during "SELECT count() FROM a_numbers PREWHERE x < 3" numbers log
exchange_during "SELECT count() FROM a_replacing FINAL" replacing log

echo "An alias of an alias"
exchange_during "SELECT anyLast(x) FROM a_outer" strings fixed_strings

echo "The alias is read by merge(), a Buffer table and a materialized view"
exchange_during "SELECT anyLast(x) FROM merge(currentDatabase(), '^a_strings$')" strings fixed_strings
exchange_during "SELECT anyLast(x) FROM buffer" strings fixed_strings
exchange_during "SELECT anyLast(x) FROM mv" strings fixed_strings

# Here the query stops at the read of `a_gate`: the other alias is analyzed, but the planner has not asked it anything yet.
echo "Before PREWHERE is planned"
exchange_during "
SELECT * FROM (SELECT sum(x) AS c FROM a_gate UNION ALL SELECT count() FROM a_numbers PREWHERE x < 3) ORDER BY c
" numbers log
echo "Before the row policy of the target is looked up"
exchange_during "
SELECT * FROM (SELECT sum(x) AS c FROM a_gate UNION ALL SELECT count() FROM a_target_filtered) ORDER BY c
" numbers_filtered other_numbers
echo "Before the set of a Set table is taken, the user has no grant on the other table"
query_with_set="SELECT * FROM (SELECT sum(x) AS c FROM a_gate UNION ALL SELECT count() FROM numbers WHERE x IN (a_ids)) ORDER BY c"
CLICKHOUSE_CLIENT_OF_QUERY="$CLICKHOUSE_CLIENT --user $user" exchange_during "$query_with_set" ids other_numbers
echo "The same with a row policy on the name in the definition of the alias"
change_during "$query_with_set" "
EXCHANGE TABLES ids AND other_numbers;
CREATE ROW POLICY policy_06443 ON ids USING 0 TO ALL;
" | grep -oF 'ACCESS_DENIED' | uniq
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES ids AND other_numbers"

# The two tables have different column types, so rows that were prepared for the one do not fit the other.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE inserted (x String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE other_inserted (x FixedString(16)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE a_inserted ENGINE = Alias('inserted');
CREATE MATERIALIZED VIEW mv_inserted (x String) ENGINE = MergeTree ORDER BY tuple() AS SELECT toString(x) AS x FROM inserted;
CREATE TABLE buffer_inserted (x String) ENGINE = Buffer(currentDatabase(), a_inserted, 1, 0, 0, 0, 0, 0, 0);
GRANT INSERT ON $CLICKHOUSE_DATABASE.a_inserted TO $user;
GRANT SELECT, INSERT ON $CLICKHOUSE_DATABASE.inserted TO $user;
"

function show_inserted()
{
    $CLICKHOUSE_CLIENT -q "
    SELECT 'String', count(), max(x) FROM inserted;
    SELECT 'FixedString', count(), max(toString(x)) FROM other_inserted;
    SELECT 'view', count() FROM mv_inserted;
    TRUNCATE TABLE inserted;
    TRUNCATE TABLE other_inserted;
    TRUNCATE TABLE mv_inserted;
    "
}

echo "INSERT into the alias, the user has no grant on the other table"
CLICKHOUSE_CLIENT_OF_QUERY="$CLICKHOUSE_CLIENT --user $user" \
    exchange_during "INSERT INTO a_inserted SETTINGS async_insert = 0 SELECT 'x' || toString(x) FROM a_gate" inserted other_inserted
show_inserted

echo "INSERT into a Buffer table over the alias, the query reads the alias too"
$CLICKHOUSE_CLIENT -q "INSERT INTO inserted VALUES ('first')"
exchange_during "INSERT INTO buffer_inserted SELECT x || ' copy' FROM a_inserted" inserted other_inserted
show_inserted

echo "INSERT into a Buffer table over the alias, every block looks the target up"
FIFO=$CLICKHOUSE_TMP/06443_$CLICKHOUSE_DATABASE.fifo
rm -f "$FIFO" && mkfifo "$FIFO"
# `Buffer` logs a warning when it converts the second block.
$CLICKHOUSE_CLIENT --send_logs_level error --async_insert 0 --input_format_parallel_parsing 0 \
    --max_insert_block_size 1 --min_insert_block_size_rows 1 \
    -q "INSERT INTO buffer_inserted FORMAT TSV" < "$FIFO" 2>&1 &
exec {fifo_fd}> "$FIFO"
echo "first" >&"$fifo_fd"
for _ in {1..600}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM inserted")" = 1 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES inserted AND other_inserted"
echo "second" >&"$fifo_fd"
exec {fifo_fd}>&-
wait
rm -f "$FIFO"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES inserted AND other_inserted"
show_inserted
