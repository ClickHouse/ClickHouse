#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Cases of ClusteredVectorMergeTree found in review: the probe of a cosine table with a reference vector of a large norm or equal to a
# centroid with ivf_epsilon, INSERT with column-level grants, the internal functions with the UUID of a table the user may not see, the
# cluster pruning of a table in a database with lazy loading, DROP TABLE under max_table_size_to_drop and with SYNC, reference vectors
# of integers or NULL or of a norm out of the range of Float32, CLEAR COLUMN of a Nested group with the vector column, and RENAME COLUMN
# of another column to the vector column.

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

echo "-- The centroid equal to the reference vector is within ivf_epsilon of the nearest"
$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -m -q "
CREATE TABLE samples_line (vec Array(Float32)) ENGINE = Memory;
INSERT INTO samples_line SELECT [toFloat32(number + 4), 1] FROM numbers(128);
CREATE TABLE line (id UInt64, vec Array(Float32))
    ENGINE = ClusteredVectorMergeTree(vec, 'cosineDistance', 2, samples = 'samples_line', clustering = groupArray(128))
    ORDER BY id FORMAT Null;
"
line_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'line'")
$CLICKHOUSE_CLIENT -q "SELECT length(__ivfProbe([4., 1.], '$line_uuid', 1, 0.1)) > 0"

echo "-- INSERT on the columns is enough to insert"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password"
$CLICKHOUSE_CLIENT -q "GRANT INSERT(id, vec) ON ${CLICKHOUSE_DATABASE}.cos TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "INSERT INTO ${CLICKHOUSE_DATABASE}.cos (id, vec) VALUES (3, [1, 0])"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM cos"

echo "-- A table the user may not see is unknown, whatever its engine"
cos_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'cos'")
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT __ivfProbe([0., 1.], '$line_uuid', 1, 0.)" 2>&1 | grep -o -m1 "UNKNOWN_TABLE"
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT __ivfProbe([0., 1.], '$cos_uuid', 1, 0.)" 2>&1 | grep -o -m1 "ACCESS_DENIED"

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
small_uuid=$($CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'small'")
$CLICKHOUSE_CLIENT -q "DROP TABLE small SETTINGS max_table_size_to_drop = 1"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = '_ivf_quantizer_$small_uuid'"

echo "-- A cosine reference vector of a norm out of the range of Float32 keeps its direction"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos ORDER BY cosineDistance(vec, [1e-50, 0.]), id LIMIT 1 SETTINGS ivf_nprobe = 1"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos ORDER BY cosineDistance(vec, [1e20, 0.]), id LIMIT 1 SETTINGS ivf_nprobe = 1"

echo "-- A stored Float64 vector of a cosine table of a norm out of the range of Float32 is found in its direction"
$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -m -q "
CREATE TABLE cos64 (id UInt64, vec Array(Float64))
    ENGINE = ClusteredVectorMergeTree(vec, 'cosineDistance', 2, samples = 'samples', clustering = groupArray(2))
    ORDER BY id FORMAT Null;
INSERT INTO cos64 VALUES (1, [1e-50, 0]), (2, [0, 1e-50]);
"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos64 ORDER BY cosineDistance(vec, [1., 0.]), id LIMIT 1 SETTINGS ivf_nprobe = 1"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos64 ORDER BY cosineDistance(vec, [0., 1.]), id LIMIT 1 SETTINGS ivf_nprobe = 1"

echo "-- A reference vector of integers is probed, a NULL one is left to the distance function"
$CLICKHOUSE_CLIENT -q "SELECT id FROM cos ORDER BY cosineDistance(vec, [1000, 0]), id LIMIT 1 SETTINGS ivf_nprobe = 1"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM (SELECT id FROM cos ORDER BY cosineDistance(vec, NULL) LIMIT 1 SETTINGS ivf_nprobe = 1)"

echo "-- CLEAR COLUMN of the Nested group of the vector column is refused"
$CLICKHOUSE_CLIENT --allow_experimental_clustered_vector_merge_tree 1 -m -q "
CREATE TABLE samples_nested (\`n.vec\` Array(Float32)) ENGINE = Memory;
INSERT INTO samples_nested VALUES ([0, 0]);
CREATE TABLE nested (id UInt64, \`n.vec\` Array(Float32))
    ENGINE = ClusteredVectorMergeTree(\`n.vec\`, 'L2Distance', 2, samples = 'samples_nested', clustering = groupArray(1))
    ORDER BY id SETTINGS share_nested_offsets = 1 FORMAT Null;
INSERT INTO nested VALUES (1, [0, 0]);
"
$CLICKHOUSE_CLIENT -q "ALTER TABLE nested CLEAR COLUMN n SETTINGS mutations_sync = 2" 2>&1 | grep -o -m1 "NOT_IMPLEMENTED"
$CLICKHOUSE_CLIENT -q "SELECT \`n.vec\` FROM nested"

echo "-- Another column can not be renamed to the vector column"
$CLICKHOUSE_CLIENT -q "ALTER TABLE cos ADD COLUMN replacement Array(Float32)"
$CLICKHOUSE_CLIENT -q "ALTER TABLE cos RENAME COLUMN vec TO old_vec, RENAME COLUMN replacement TO vec" 2>&1 | grep -o -m1 "NOT_IMPLEMENTED"

echo "-- DROP TABLE SYNC drops the centroids table synchronously"
$CLICKHOUSE_CLIENT -q "DROP TABLE line SYNC"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.dropped_tables WHERE database = currentDatabase() AND startsWith(table, '_ivf_quantizer_')"

$CLICKHOUSE_CLIENT -q "DROP USER $user"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS cos; DROP TABLE IF EXISTS cos64; DROP TABLE IF EXISTS line; DROP TABLE IF EXISTS nested; DROP TABLE IF EXISTS small; DROP TABLE IF EXISTS samples_line; DROP TABLE IF EXISTS samples_nested; DROP TABLE IF EXISTS samples;"
