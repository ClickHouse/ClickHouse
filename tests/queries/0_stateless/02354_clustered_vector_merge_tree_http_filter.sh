#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# The filter parameter of the HTTP interface applies to the query of the user, not to the internal query which finds the nearest
# clusters of a ClusteredVectorMergeTree table.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;
INSERT INTO tab VALUES (1, [0, 0]), (2, [100, 100]), (3, [1, 1]);
"

QUERY="SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 2"
for nprobe in 0 1; do
    ${CLICKHOUSE_CURL} -sS -G "${CLICKHOUSE_URL}" \
        --data-urlencode "query=$QUERY SETTINGS ivf_nprobe = $nprobe" \
        --data-urlencode "filter=id != 1"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tab; DROP TABLE IF EXISTS samples;"
