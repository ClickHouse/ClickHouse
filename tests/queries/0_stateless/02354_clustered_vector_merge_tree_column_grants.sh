#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# A user who may read only some columns of a ClusteredVectorMergeTree table can search it. The pruning by cluster reads the cid
# column, which the query does not ask for: without SELECT on it, the query is not rewritten, and it reads every cluster.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

USER="${CLICKHOUSE_DATABASE}_reader"
DB="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE tab (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2)) ORDER BY id FORMAT Null;
INSERT INTO tab VALUES (1, [0, 0]), (2, [100, 100]), (3, [1, 1]), (4, [99, 99]);
DROP USER IF EXISTS $USER;
CREATE USER $USER IDENTIFIED WITH no_password;
GRANT SELECT(id, vec) ON $DB.tab TO $USER;
"
UUID=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'tab'")
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON $DB.\`_ivf_quantizer_$UUID\` TO $USER"

SEARCH="SELECT groupArray(id) FROM (SELECT id FROM $DB.tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 3 SETTINGS ivf_nprobe = 1)"

echo "Without SELECT on cid: not rewritten, every cluster is read"
$CLICKHOUSE_CLIENT --user "$USER" -q "$SEARCH"

echo "With SELECT on cid: only the nearest cluster is read"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(cid) ON $DB.tab TO $USER"
$CLICKHOUSE_CLIENT --user "$USER" -q "$SEARCH"

$CLICKHOUSE_CLIENT -q "DROP USER $USER"
