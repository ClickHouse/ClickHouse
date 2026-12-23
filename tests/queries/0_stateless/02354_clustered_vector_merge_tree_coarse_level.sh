#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Tests that training derives a coarse level (level 1) from the leaves when there are at least 8192 of them, written together with
# the leaves as one generation, and none below that. Inserts and vector search keep working with the coarse level present, and the
# nearest clusters found under the coarse level are the nearest leaves.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

POINT="[toFloat32((cityHash64(number, 1) % 100000) / 1000), toFloat32((cityHash64(number, 2) % 100000) / 1000), toFloat32((cityHash64(number, 3) % 100000) / 1000)]"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT $POINT FROM numbers(20000);
CREATE TABLE tab_large (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 3, samples = 'samples', clustering = hierarchicalKMeans(8192, 16, 20, 20000, 42)) ORDER BY id FORMAT Null;
CREATE TABLE tab_small (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 3, samples = 'samples', clustering = hierarchicalKMeans(100, 16, 20, 20000, 42)) ORDER BY id FORMAT Null;
" --allow_experimental_clustered_vector_merge_tree 1

for table in tab_large tab_small; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO $table (id, vec) SELECT number, $POINT FROM numbers(1000)"
done

function centroids_of()
{
    local uuid
    uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'")
    echo "\`_ivf_quantizer_$uuid\`"
}

echo "Levels: number of centroids, ranges of cluster ids, parents"
for table in tab_large tab_small; do
    $CLICKHOUSE_CLIENT -q "SELECT '$table', level, count(), countIf(cid_end != 0), countIf(parent != 0) FROM $(centroids_of $table) GROUP BY level ORDER BY level"
done

echo "Leaves and coarse centroids are one complete generation"
$CLICKHOUSE_CLIENT -q "SELECT uniqExact(generation), any(generation_size) = count() FROM $(centroids_of tab_large)"

echo "Rows are assigned to leaves only"
$CLICKHOUSE_CLIENT -q "SELECT count(), countIf(cid IN (SELECT cid FROM $(centroids_of tab_large) WHERE level = 0)) FROM tab_large"

echo "Vector search reads only the probed clusters"
$CLICKHOUSE_CLIENT -q "EXPLAIN indexes = 1 SELECT id FROM tab_large ORDER BY L2Distance(vec, [1., 2., 3.]) LIMIT 5 SETTINGS ivf_nprobe = 4" | grep -o "cid in [0-9]*-element set"

echo "Every leaf has a coarse centroid as parent; coarse ids are below 2^40, leaf ids above"
$CLICKHOUSE_CLIENT -q "
SELECT countIf(parent IN (SELECT cid FROM $(centroids_of tab_large) WHERE level = 1)),
       (SELECT max(cid) < bitShiftLeft(toUInt64(1), 40) FROM $(centroids_of tab_large) WHERE level = 1),
       min(cid) >= bitShiftLeft(toUInt64(1), 40)
FROM $(centroids_of tab_large) WHERE level = 0"

echo "The leaves under one coarse centroid have neighbouring cluster ids"
$CLICKHOUSE_CLIENT -q "
SELECT countIf(parent != previous) = uniqExact(parent)
FROM (SELECT parent, lagInFrame(parent, 1, 0) OVER (ORDER BY cid ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS previous
      FROM $(centroids_of tab_large) WHERE level = 0)"

echo "Probing under the coarse level finds the nearest leaves"
# The 8 leaves nearest to 50 vectors, by __ivfProbe and by a scan of all leaves: they agree for at least 90% of the leaves.
uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'tab_large'")
$CLICKHOUSE_CLIENT -q "
SELECT sum(length(arrayIntersect(probed, exact))) >= 0.9 * 50 * 8
FROM
(
    SELECT
        __ivfProbe(q, '$uuid', 8, 0.) AS probed,
        arraySlice(arrayMap(x -> x.2, arraySort(arrayMap(c -> (L2Distance(c.2, q), c.1), leaves))), 1, 8) AS exact
    FROM (SELECT $POINT AS q FROM numbers(50000, 50))
    CROSS JOIN (SELECT groupArray((cid, vec)) AS leaves FROM $(centroids_of tab_large) WHERE level = 0)
)"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tab_large; DROP TABLE IF EXISTS tab_small; DROP TABLE IF EXISTS samples;"
