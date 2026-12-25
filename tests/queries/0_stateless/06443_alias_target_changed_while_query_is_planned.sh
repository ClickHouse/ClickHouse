#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel, no-fasttest: the failpoint pauses the first read through any `Alias` on the server.

# A read through an `Alias` looks its target up by name after the query was analyzed with an earlier lookup. If the target
# no longer fits that analysis, the query must stop with an error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT=alias_read_pause_before_target_lookup

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS a, a_altered, strings, fixed_strings, altered, other_strings, merge_tree, sharded, not_sharded, no_rows, local"
}
trap cleanup EXIT

function print_result_or_error_name()
{
    local out
    out=$($CLICKHOUSE_CLIENT -q "$1" 2>&1)
    if grep -q -F '(INCOMPATIBLE_COLUMNS)' <<< "$out"; then echo "INCOMPATIBLE_COLUMNS"; else echo "$out"; fi
}

# Runs the query $1, and the statement $2 after the query was analyzed and before it looks the target up again.
function change_during()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT"
    print_result_or_error_name "$1" &
    timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE" || echo "The query did not reach the failpoint"
    $CLICKHOUSE_CLIENT -q "$2"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
    wait
}

$CLICKHOUSE_CLIENT -q "
CREATE TABLE strings (x String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE other_strings (x String) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE fixed_strings (x FixedString(16)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE altered (x String) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO strings SELECT 'a string';
INSERT INTO other_strings SELECT 'another string';
INSERT INTO fixed_strings SELECT 'a fixed string';
INSERT INTO altered SELECT 'to be altered';

CREATE TABLE local (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE merge_tree (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO local SELECT number FROM numbers(10);
INSERT INTO merge_tree SELECT number FROM numbers(10);

CREATE TABLE a ENGINE = Alias('strings');
CREATE TABLE a_altered ENGINE = Alias('altered');
"

echo "String to FixedString"
change_during "SELECT anyLast(x) FROM a" "EXCHANGE TABLES strings AND fixed_strings"
echo "The same query after the exchange"
print_result_or_error_name "SELECT toTypeName(anyLast(x)), anyLast(x) = 'a fixed string' FROM a"

echo "The same column types"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES strings AND fixed_strings"
change_during "SELECT anyLast(x) FROM a" "EXCHANGE TABLES strings AND other_strings"

echo "ALTER of a column that the query reads"
change_during "SELECT anyLast(x) FROM a_altered SETTINGS enable_shared_storage_snapshot_in_query = 0" "ALTER TABLE altered MODIFY COLUMN x FixedString(16)"

$CLICKHOUSE_CLIENT -q "
DROP TABLE a;
CREATE TABLE a ENGINE = Alias('sharded');
CREATE TABLE sharded (x UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), local);
"

echo "Distributed to MergeTree"
change_during "SELECT sum(x) FROM a" "EXCHANGE TABLES sharded AND merge_tree"
echo "MergeTree to Distributed"
change_during "SELECT sum(x) FROM a" "EXCHANGE TABLES sharded AND merge_tree"

$CLICKHOUSE_CLIENT -q "
DROP TABLE sharded;
CREATE TABLE sharded (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), local, x);
CREATE TABLE not_sharded (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), local);
CREATE VIEW no_rows AS SELECT x FROM local WHERE 0;
"

echo "Distributed with a sharding key, the query needs one shard"
# Shards are skipped for an `Alias` only if the query also reads a view or a `Distributed` table.
SHARDS_QUERY="SELECT count() FROM a WHERE x = 1 UNION ALL SELECT x FROM no_rows SETTINGS optimize_skip_unused_shards = 1, distributed_group_by_no_merge = 1"
$CLICKHOUSE_CLIENT -q "$SHARDS_QUERY"
echo "Distributed with a sharding key to Distributed without it, the query needs both shards"
change_during "$SHARDS_QUERY" "EXCHANGE TABLES sharded AND not_sharded"
