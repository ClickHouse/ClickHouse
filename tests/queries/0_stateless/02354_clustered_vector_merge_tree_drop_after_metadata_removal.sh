#!/usr/bin/env bash
# Tags: no-parallel, no-replicated-database, no-ordinary-database, no-shared-catalog, no-fasttest
# no-parallel, no-fasttest: the failpoint below is server-global, so a concurrent DROP TABLE would consume it.
# no-replicated-database, no-ordinary-database, no-shared-catalog: the engine is supported in Atomic databases only.

# A DROP TABLE of a ClusteredVectorMergeTree table which fails after the table is gone drops its hidden centroids table as well:
# retrying the drop of the table can not reach it anymore.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -m -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = Memory;
INSERT INTO samples VALUES ([0, 0]), ([100, 100]);
CREATE TABLE t (vec Array(Float32))
    ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2))
    ORDER BY tuple() FORMAT Null;
"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT drop_table_fail_after_metadata_drop"
$CLICKHOUSE_CLIENT -q "DROP TABLE t" 2>&1 | grep -o -m1 "FAULT_INJECTED"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT drop_table_fail_after_metadata_drop"

$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS samples;"
