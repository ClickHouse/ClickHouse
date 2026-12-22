#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-shared-catalog
# The engine is supported in Atomic databases only.

# Tests the grants needed for a ClusteredVectorMergeTree table. Like the inner table of a materialized view, its hidden centroids
# table is used through the grants on the table: INSERT and SELECT on the table are enough. The internal functions which use the
# centroids need grants on the table. CREATE TABLE requires SELECT on the samples table, and training reads the samples with the row
# policies of the user who created the table.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

USER_RW="${CLICKHOUSE_DATABASE}_rw"
USER_CREATE="${CLICKHOUSE_DATABASE}_create"
DB="${CLICKHOUSE_DATABASE}"

# The hidden objects of a table are named after its UUID.
function uuid_of() { $CLICKHOUSE_CLIENT -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '$1'"; }
ENGINE="ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(4))"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE samples (vec Array(Float32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO samples SELECT [toFloat32(number % 10), toFloat32(number % 7)] FROM numbers(1000);
CREATE TABLE tab (id UInt64, vec Array(Float32))
$ENGINE ORDER BY id FORMAT Null;
DROP USER IF EXISTS $USER_RW, $USER_CREATE;
CREATE USER $USER_RW IDENTIFIED WITH no_password;
CREATE USER $USER_CREATE IDENTIFIED WITH no_password;
GRANT SELECT, INSERT ON $DB.tab TO $USER_RW;
GRANT CREATE TABLE ON $DB.* TO $USER_CREATE;
GRANT TABLE ENGINE ON MergeTree TO $USER_CREATE;
GRANT TABLE ENGINE ON ClusteredVectorMergeTree TO $USER_CREATE;
" --allow_experimental_clustered_vector_merge_tree 1

UUID=$(uuid_of tab)

INSERT="INSERT INTO $DB.tab (id, vec) SELECT number, [toFloat32(number % 10), toFloat32(number % 7)] FROM numbers(100)"
SEARCH="SELECT count() FROM (SELECT id FROM $DB.tab ORDER BY L2Distance(vec, [1., 1.]) LIMIT 3 SETTINGS ivf_nprobe = 2)"

echo "SELECT and INSERT on the table are enough"
$CLICKHOUSE_CLIENT --user "$USER_RW" -q "$INSERT"
$CLICKHOUSE_CLIENT --user "$USER_RW" -q "$SEARCH"
$CLICKHOUSE_CLIENT --user "$USER_RW" -q "EXPLAIN indexes = 1 SELECT id FROM $DB.tab ORDER BY L2Distance(vec, [1., 1.]) LIMIT 3 SETTINGS ivf_nprobe = 2" | grep -o "cid in [0-9]*-element set"

echo "The internal functions need grants on the table"
$CLICKHOUSE_CLIENT --user "$USER_CREATE" -q "SELECT __ivfAssign([1., 1.], '$UUID')" 2>&1 | grep -o "ACCESS_DENIED" | head -1
$CLICKHOUSE_CLIENT --user "$USER_CREATE" -q "SELECT __ivfProbe([1., 1.], '$UUID', 2, 0.)" 2>&1 | grep -o "ACCESS_DENIED" | head -1
$CLICKHOUSE_CLIENT --user "$USER_RW" -q "SELECT length(__ivfProbe([1., 1.], '$UUID', 2, 0.))"

echo "CREATE TABLE requires SELECT on the samples table"
$CLICKHOUSE_CLIENT --user "$USER_CREATE" --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE $DB.tab2 (id UInt64, vec Array(Float32)) $ENGINE ORDER BY id" 2>&1 | grep -o "ACCESS_DENIED" | head -1
$CLICKHOUSE_CLIENT -q "EXISTS TABLE tab2"

echo "Training reads the samples with the row policies of the user who created the table"
$CLICKHOUSE_CLIENT -q "
GRANT SELECT ON $DB.samples TO $USER_CREATE;
CREATE ROW POLICY ${DB}_hide_samples ON $DB.samples USING 0 TO $USER_CREATE;"
$CLICKHOUSE_CLIENT --user "$USER_CREATE" --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE $DB.tab3 (id UInt64, vec Array(Float32)) $ENGINE ORDER BY id" 2>&1 | grep -o -m1 "The clustering function must return 4 centroids at level 0" | head -1
$CLICKHOUSE_CLIENT -q "EXISTS TABLE tab3"
# More clusters than the samples table has rows: the error does not disclose the number of rows hidden by the policy.
$CLICKHOUSE_CLIENT --user "$USER_CREATE" --allow_experimental_clustered_vector_merge_tree 1 -q "
CREATE TABLE $DB.tab4 (id UInt64, vec Array(Float32))
ENGINE = ClusteredVectorMergeTree(vec, 'L2Distance', 2, samples = 'samples', clustering = hierarchicalKMeans(2000)) ORDER BY id" 2>&1 \
    | grep -o -m1 -e "The clustering function must return 2000 centroids at level 0" -e "1000 rows" | head -1
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY ${DB}_hide_samples ON $DB.samples"

$CLICKHOUSE_CLIENT -q "DROP USER $USER_RW, $USER_CREATE"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tab2; DROP TABLE IF EXISTS tab3; DROP TABLE IF EXISTS tab4; DROP TABLE IF EXISTS tab; DROP TABLE IF EXISTS samples;"
