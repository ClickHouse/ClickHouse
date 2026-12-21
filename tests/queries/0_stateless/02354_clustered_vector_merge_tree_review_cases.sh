#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Cases of ClusteredVectorMergeTree found in review: the probe of a cosine table with a reference vector of a large norm, INSERT with
# column-level grants, the cluster pruning of a table in a database with lazy loading, and DROP TABLE under max_table_size_to_drop.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
lazy_db="${CLICKHOUSE_DATABASE}_lazy"
$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS $lazy_db"

$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -m -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = Memory;
INSERT INTO samples VALUES ([0, 1]), ([1, 0]);
CREATE TABLE cos (id UInt64, vec Array(Float32))
    ENGINE = ClusteredVectorMergeTree(vec, 'cosineDistance', 2, samples = 'samples', clustering = groupArray(2))
    ORDER BY id FORMAT Null;
INSERT INTO cos VALUES (1, [0, 1]), (2, [1, 0]);
"

echo "-- The cosine distance does not depend on the norm of the reference vector"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos ORDER BY cosineDistance(vec, [1., 0.]) LIMIT 1 SETTINGS ivf_nprobe = 1"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos ORDER BY cosineDistance(vec, [1e10, 0.]) LIMIT 1 SETTINGS ivf_nprobe = 1"

echo "-- INSERT on the columns is enough to insert"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT -q "GRANT INSERT(id, vec) ON ${CLICKHOUSE_DATABASE}.cos TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "INSERT INTO ${CLICKHOUSE_DATABASE}.cos (id, vec) VALUES (3, [1, 0])"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cos"

echo "-- The clusters are pruned in a database with lazy loading after it is attached again"
$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -m -q "
CREATE DATABASE $lazy_db ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE $lazy_db.t (id UInt64, vec Array(Float32))
    ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = '${CLICKHOUSE_DATABASE}.samples', clustering = groupArray(2))
    ORDER BY id FORMAT Null;
INSERT INTO $lazy_db.t VALUES (1, [0, 1]), (2, [1, 0]);
DETACH DATABASE $lazy_db SYNC;
ATTACH DATABASE $lazy_db;
"
$CLICKHOUSE_CLIENT -q "
SELECT count() FROM (EXPLAIN indexes = 1 SELECT id FROM $lazy_db.t ORDER BY L2Distance(vec, [0., 1.]) LIMIT 1 SETTINGS ivf_nprobe = 1)
WHERE explain LIKE '%cid in 1-element set%'"
$CLICKHOUSE_CLIENT -q "DROP DATABASE $lazy_db"

echo "-- DROP TABLE drops the centroids table regardless of max_table_size_to_drop, which applies to the table"
$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE small (vec Array(Float32))
    ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = groupArray(2))
    ORDER BY tuple() FORMAT Null"
$CLICKHOUSE_CLIENT -q "DROP TABLE small SETTINGS max_table_size_to_drop = 1"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND startsWith(name, '_ivf_quantizer_')"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
