#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Tests that training gives the leaves ranges of cluster ids within epoch 0, i.e. [2^40, 2^55) (the ids below 2^40 are for the
# coarse level), so that a later epoch can get ids of its own: the ranges start at 2^40, end at 2^55, do not overlap and leave no
# gaps, and the rows of the table get ids of epoch 0.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

POINT="[toFloat32((cityHash64(number, 1) % 100000) / 1000), toFloat32((cityHash64(number, 2) % 100000) / 1000), toFloat32((cityHash64(number, 3) % 100000) / 1000)]"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT $POINT FROM numbers(5000);
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 3, samples = 'samples', clustering = hierarchicalKMeans(100, 16, 20, 5000, 42)) ORDER BY id FORMAT Null;
" --allow_experimental_clustered_vector_merge_tree 1

$CLICKHOUSE_CLIENT -q "INSERT INTO tab (id, vec) SELECT number, $POINT FROM numbers(1000)"

uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'tab'")
centroids="\`_ivf_quantizer_$uuid\`"

echo "Leaves: count, first id is 2^40, end of the last range, ranges cover the leaf ids of epoch 0 exactly, contiguous, all in epoch 0"
$CLICKHOUSE_CLIENT -q "
SELECT count(), min(cid) = bitShiftLeft(toUInt64(1), 40), max(cid_end) = bitShiftLeft(toUInt64(1), 55),
       sum(cid_end - cid) = bitShiftLeft(toUInt64(1), 55) - bitShiftLeft(toUInt64(1), 40),
       arrayAll((a, b) -> a = b, arrayPopBack(groupArray(cid_end)), arrayPopFront(groupArray(cid))),
       max(bitShiftRight(cid_end - 1, 55)) = 0
FROM (SELECT cid, cid_end FROM $centroids WHERE level = 0 ORDER BY cid)"

echo "Rows of the table are assigned ids of epoch 0"
$CLICKHOUSE_CLIENT -q "SELECT count(), countIf(bitShiftRight(cid, 55) = 0) FROM tab"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tab; DROP TABLE IF EXISTS samples;"
