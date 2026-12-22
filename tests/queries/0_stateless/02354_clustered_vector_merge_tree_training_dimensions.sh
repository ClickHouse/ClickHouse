#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Tests that CREATE TABLE of an IVF organization fails if the clustering function returns centroids with a dimension other than
# the declared one: neither the table nor its hidden objects are left behind.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The samples have 3 dimensions, the index declares 2.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT [toFloat32(number), 0, 1] FROM numbers(100);
"
# The output is collected before it is searched: a pipe into grep -m1 ends at the first match, which may be the error logged by the
# server (send_logs_level) before the CREATE has dropped its hidden objects, and the client dies of SIGPIPE.
output=$($CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4)) ORDER BY id
" 2>&1)
grep -o -m1 "The clustering function must return centroids with 2 dimensions" <<< "$output" | head -1

$CLICKHOUSE_CLIENT -q "EXISTS TABLE tab"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_ivf_')"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tab; DROP TABLE IF EXISTS samples;"
