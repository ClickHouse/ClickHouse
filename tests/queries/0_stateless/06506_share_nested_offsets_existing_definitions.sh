#!/usr/bin/env bash

# A table with `share_nested_offsets = 0` created by an older version can have a definition that names `n` of `n.a`, `n.b`.
# Such definitions are made here with shared offsets, then the server configuration turns the setting off.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR}"
mkdir -p "${DATA_DIR}"

function run_shared()
{
    $CLICKHOUSE_LOCAL --path "${DATA_DIR}/$1" --query "$2"
}

function run_independent()
{
    $CLICKHOUSE_LOCAL --path "${DATA_DIR}/$1" --query "$2" -- --merge_tree.share_nested_offsets=0
}

function fails_with_unknown_identifier()
{
    local output
    output=$(run_independent "$1" "$2" 2>&1)
    [[ $output == *UNKNOWN_IDENTIFIER* ]] && echo "UNKNOWN_IDENTIFIER" || echo "Unexpected: $output"
}

# No rows: a Wide part written with shared offsets is not readable with independent ones.
run_shared data "
    CREATE TABLE d (k UInt64, n Nested(a UInt64, b String), c String DEFAULT toString(n), m String MATERIALIZED toString(n))
        ENGINE = MergeTree ORDER BY k;
    CREATE TABLE proj (k UInt64, n Nested(a UInt64, b String), PROJECTION p (SELECT k, n ORDER BY k)) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE alias_shared (k UInt64, n Nested(a UInt64, b String), x String ALIAS toString(n))
        ENGINE = MergeTree ORDER BY k SETTINGS share_nested_offsets = 1;
    CREATE TABLE alias_unset (k UInt64, n Nested(a UInt64, b String), x String ALIAS toString(n)) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE alias_merge (k UInt64, x String) ENGINE = Merge(currentDatabase(), '^alias_(shared|unset)\$');
"
run_shared key "CREATE TABLE key (k UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY (k, n)"
run_shared idx "CREATE TABLE idx (k UInt64, n Nested(a UInt64, b String), INDEX i length(n) TYPE minmax) ENGINE = MergeTree ORDER BY k"

echo "A table with such a default loads, INSERT fails"
run_independent data "SELECT count() FROM d"
fails_with_unknown_identifier data "INSERT INTO d (k, n.a, n.b) VALUES (1, [3], ['x', 'y'])"

echo "The columns can be repaired one at a time"
run_independent data "
    ALTER TABLE d DROP COLUMN m;
    ALTER TABLE d MODIFY COLUMN c String DEFAULT toString(n.a);
    INSERT INTO d (k, n.a, n.b) VALUES (1, [3], ['x', 'y']);
    SELECT k, n.a, n.b, c FROM d;
"

echo "A table with such a projection loads without the projection, which can be dropped"
run_shared data "SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = 'proj'"
run_independent data "SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = 'proj'"
run_independent data "
    SELECT count() FROM proj;
    ALTER TABLE proj DROP PROJECTION p;
    INSERT INTO proj VALUES (1, [3], ['x', 'y']);
    SELECT * FROM proj;
"

echo "Merge resolves such an ALIAS with the setting of each table, not of the first one"
fails_with_unknown_identifier data "SELECT k, x FROM alias_merge"

echo "A table with such a key or skip index does not load"
fails_with_unknown_identifier key "SELECT count() FROM key"
fails_with_unknown_identifier idx "SELECT count() FROM idx"

rm -rf "${DATA_DIR}"
