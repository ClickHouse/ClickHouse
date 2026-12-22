#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Tests the contract for the result of the clustering function of an IVF organization: a tree of centroids as named
# tuples is accepted (the index assigns its own cluster ids to the leaves, in their order), malformed trees fail CREATE TABLE, and
# other result types are rejected.
# groupArray over prepared centroids stands in for a clustering function which returns a tree.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

TREE="Tuple(cid UInt32, vec Array(Float32), parent UInt32, level UInt8)"

function create_table()
{
    $CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -q "
    CREATE TABLE $1 (id UInt64, vec Array(Float32))
    ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = '$2', clustering = groupArray(4)) ORDER BY id FORMAT Null"
}

# The output is collected before it is searched: a pipe into grep -m1 or head ends at the first match, which may be the error
# logged by the server (send_logs_level) before the CREATE has dropped its hidden objects, and the client dies of SIGPIPE.
function create_table_error()
{
    local output
    output=$(create_table "$1" "$2" 2>&1)
    grep -o -m1 "$3" <<< "$output" | head -1
}

# The elements of the tuple are matched by name; the leaves keep their order.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE samples_tree (vec $TREE) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples_tree VALUES ((10, [0, 0], 0, 0)), ((20, [10, 0], 0, 0)), ((30, [0, 10], 0, 0)), ((40, [10, 10], 0, 0));
CREATE TABLE samples_duplicate_cid (vec $TREE) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples_duplicate_cid VALUES ((10, [0, 0], 0, 0)), ((10, [10, 0], 0, 0)), ((30, [0, 10], 0, 0)), ((40, [10, 10], 0, 0));
CREATE TABLE samples_top_parent (vec $TREE) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples_top_parent VALUES ((10, [0, 0], 7, 0)), ((20, [10, 0], 7, 0)), ((30, [0, 10], 7, 0)), ((40, [10, 10], 7, 0));
CREATE TABLE samples_unnamed (vec Tuple(Array(Float32), UInt8, UInt32, UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples_unnamed SELECT ([0, 0], 0, number + 1, 0) FROM numbers(4);
CREATE TABLE samples_no_parent (vec Tuple(vec Array(Float32), level UInt8, cid UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples_no_parent SELECT ([0, 0], 0, number + 1) FROM numbers(4);
"

echo "Tree of centroids"
create_table tab samples_tree
$CLICKHOUSE_CLIENT -q "INSERT INTO tab (id, vec) VALUES (1, [1, 1]), (2, [9, 1]), (3, [1, 9]), (4, [9, 9])"
$CLICKHOUSE_CLIENT -q "SELECT id, dense_rank() OVER (ORDER BY cid) FROM tab ORDER BY id"

echo "Malformed trees fail CREATE TABLE"
create_table_error tab_duplicate_cid samples_duplicate_cid "The clustering function must return [^:]*"
create_table_error tab_top_parent samples_top_parent "The clustering function must return [^:]*"
# Only the hidden centroids table of tab remains.
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND (name IN ('tab_duplicate_cid', 'tab_top_parent') OR startsWith(name, '_ivf_'))"

echo "Other result types are rejected"
create_table_error tab_unnamed samples_unnamed "BAD_ARGUMENTS"
create_table_error tab_no_parent samples_no_parent "BAD_ARGUMENTS"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tab_unnamed; DROP TABLE IF EXISTS tab_no_parent; DROP TABLE IF EXISTS tab_duplicate_cid; DROP TABLE IF EXISTS tab_top_parent; DROP TABLE IF EXISTS tab_tree; DROP TABLE IF EXISTS tab; DROP TABLE IF EXISTS samples_duplicate_cid; DROP TABLE IF EXISTS samples_no_parent; DROP TABLE IF EXISTS samples_top_parent; DROP TABLE IF EXISTS samples_tree; DROP TABLE IF EXISTS samples_unnamed; DROP TABLE IF EXISTS samples;"
