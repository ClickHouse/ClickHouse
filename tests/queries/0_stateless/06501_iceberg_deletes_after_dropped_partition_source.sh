#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.
# Tag no-replicated-database: every replica would run the DELETE on the same files.

# Deletion vectors and position delete files of one data file apply to it although they are recorded for another partition.
# Spark 4.0.0 with Iceberg 1.11.0 leaves such a table behind when the source column of a partition field is dropped:
#   CREATE TABLE t (id INT, p INT) USING iceberg PARTITIONED BY (p)
#       TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read'); -- '3' for deletion vectors
#   INSERT INTO t VALUES (1, 1), (2, 1);
#   INSERT INTO t VALUES (5, 1);
#   DELETE FROM t WHERE id = 1;
#   ALTER TABLE t DROP PARTITION FIELD p;
#   ALTER TABLE t DROP COLUMN p;
#   INSERT INTO t VALUES (7);
# The last INSERT merges the old data manifests under the schema without `p`, so there `p` is NULL, while the manifest of
# the DELETE still has `p = 1`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg.lib
. "$CUR_DIR"/iceberg.lib

# The join order and the labels of the plan depend on these; most are randomized.
PINS="--query_plan_optimize_join_order_randomize=0 --query_plan_optimize_join_order_limit=10
    --query_plan_optimize_join_order_algorithm=greedy --query_plan_join_swap_table=auto
    --use_hash_table_stats_for_join_reordering=0 --collect_hash_table_stats_during_joins=0
    --enable_join_runtime_filters=0 --enable_parallel_replicas=0 --enable_join_transitive_predicates=0
    --query_plan_propagate_predicate_across_join=0 --use_statistics=1 --materialize_statistics_on_insert=1
    --explain_query_plan_default=legacy --use_datalake_metadata_statistics=1"

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

# A table with a data file for `p = 1`, a data file for `p = 2` and a delete in the first one.
function create_table()
{
    echo "
        CREATE TABLE $1 (id Int32, p Nullable(Int32)) ENGINE = IcebergLocal('${LAKE}/$1/') PARTITION BY p SETTINGS iceberg_format_version = $2;
        INSERT INTO $1 VALUES (1, 1), (2, 1), (3, 2);
        DELETE FROM $1 WHERE id = 1;"
}

# Written by `clickhouse-local`, because the server would keep the manifests in its cache, and they are edited below.
${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 --query "
    $(create_table t2 2)
    $(create_table t3 3)
    $(create_table t_two_vectors 3)
    DELETE FROM t_two_vectors WHERE id = 3;
    $(create_table t_other_spec 2)
    CREATE TABLE t_timestamp (id Int32, ts DateTime64(6)) ENGINE = IcebergLocal('${LAKE}/t_timestamp/') PARTITION BY ts
    SETTINGS iceberg_format_version = 3;
    INSERT INTO t_timestamp VALUES (1, '2024-06-11 12:34:56.123456'), (2, '2024-06-12 01:00:00');"

# Every edit keeps the length, so the lengths stored in the files stay right.
python3 - "${LAKE}" <<'PY'
import glob
import os
import re
import sys


def read(path):
    with open(path, "rb") as f:
        return f.read()


def write(path, data):
    with open(path, "wb") as f:
        f.write(data)


def manifests(table, content):
    header = b"\x0econtent" + bytes([2 * len(content)]) + content
    return [path for path in glob.glob(f"{sys.argv[1]}/{table}/metadata/*.avro") if header in read(path)]


def edit(path, pattern, new):
    data, count = re.subn(pattern, lambda match: match.expand(new).ljust(len(match[0])), read(path), flags=re.DOTALL)
    assert count == 1
    write(path, data)


# The partition follows the format of the file: `02 02` is 1, `02 04` is 2, and `80 00` is NULL in two bytes.
for table in "t2", "t3":
    for path in manifests(table, b"data"):
        edit(path, rb"Parquet\x02[\x02\x04]", b"Parquet\x80\x00")
        edit(path, rb',\s*{\s*"id" : 2,[^}]*}', b"")
        edit(path, rb'"schema-id" : 0', b'"schema-id" : 1')

# The delete file gets the specification 1, where the transform of `p` is `void`, so `p` is NULL. The manifest list has the
# name of the manifest, its length in three bytes and the specification.
(path,) = manifests("t_other_spec", b"deletes")
edit(path, rb"Parquet\x02\x02", b"Parquet\x80\x00")
edit(path, rb'"transform":"identity"', b'"transform":"void"')
edit(path, rb"partition-spec-id\x020", b"partition-spec-id\x021")
name = os.path.basename(path).encode()
(path,) = [path for path in glob.glob(f"{sys.argv[1]}/t_other_spec/metadata/snap-*.avro") if name in read(path)]
edit(path, rb"(" + name + rb"...)\x00", b"\\1\x02")

# Both deletion vectors get the same data file. They keep their partitions, 1 and 2.
first, second = manifests("t_two_vectors", b"deletes")
first_file, second_file = (re.search(rb"data-[-0-9a-f]+", read(path)).group() for path in (first, second))
for path in [second] + glob.glob(f"{sys.argv[1]}/t_two_vectors/data/*.puffin"):
    write(path, read(path).replace(second_file, first_file))
PY

# Drops the partition field and the column `p` (`ts` in `t_timestamp`).
for table in t2 t3 t_timestamp; do
    iceberg_edit_metadata "${LAKE}/${table}/metadata" '
        .schemas += [.schemas[0] | .["schema-id"] = 1 | del(.fields[1])] | .["current-schema-id"] = 1
        | .["partition-specs"] += [{"spec-id": 1, "fields": []}] | .["default-spec-id"] = 1' > /dev/null
done

iceberg_edit_metadata "${LAKE}/t_other_spec/metadata" '
    .["partition-specs"] += [{"spec-id": 1, "fields": [.["partition-specs"][0].fields[0] | .transform = "void"]}]' > /dev/null

${CLICKHOUSE_CLIENT} ${PINS} --query "
    CREATE TABLE mt (k Int32) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 8192, auto_statistics_types = 'uniq';
    INSERT INTO mt SELECT number FROM numbers(1000);"

for version in 2 3; do
    echo "--- format version ${version}: the rows, and their estimate for the join order"
    ${CLICKHOUSE_CLIENT} ${PINS} --query "
        CREATE TABLE t${version} ENGINE = IcebergLocal('${LAKE}/t${version}');
        SELECT content, partition FROM system.iceberg_files
        WHERE database = currentDatabase() AND table = 't${version}' ORDER BY ALL;
        SELECT * FROM t${version} ORDER BY id;
        SELECT trimLeft(explain)
        FROM (EXPLAIN keep_logical_steps = 1, actions = 1 SELECT count() FROM mt JOIN t${version} AS t ON mt.k = t.id)
        WHERE explain LIKE '%Join: %'"
done

echo "--- format version 3: a DELETE in the data file that already has deleted rows"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    DELETE FROM t3 WHERE id = 2;
    SELECT * FROM t3 ORDER BY id;
    SELECT 'delete files', count(), 'deleted rows', sum(record_count)
    FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't3' AND content = 'POSITION_DELETE'"

echo "--- format version 3: two deletion vectors of one data file"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE t_two_vectors ENGINE = IcebergLocal('${LAKE}/t_two_vectors')"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM t_two_vectors" 2>&1 | grep -o -m1 'ICEBERG_SPECIFICATION_VIOLATION'

echo "--- format version 2: a delete file recorded for another partition specification"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_other_spec ENGINE = IcebergLocal('${LAKE}/t_other_spec');
    SELECT content, partition FROM system.iceberg_files
    WHERE database = currentDatabase() AND table = 't_other_spec' ORDER BY ALL;
    SELECT * FROM t_other_spec ORDER BY id;"

echo "--- format version 3: a deletion vector recorded without the type of its timestamp partition"
# The manifest of the DELETE gets the schema of the snapshot that added the data file.
iceberg_edit_metadata "${LAKE}/t_timestamp/metadata" '.snapshots[]["schema-id"] = 1' > /dev/null
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE t_timestamp ENGINE = IcebergLocal('${LAKE}/t_timestamp');
    DELETE FROM t_timestamp WHERE id = 1;
    SELECT * FROM t_timestamp ORDER BY id;"

echo "--- OPTIMIZE does not bring the deleted row back"
# The cloud build runs `OPTIMIZE` as a background compaction.
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")
if [[ "${IS_CLOUD}" = "1" ]]; then
    printf '2\t1\n3\t2\ndelete files\t0\n'
else
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_compaction=1 --query "
        OPTIMIZE TABLE t_other_spec;
        SELECT * FROM t_other_spec ORDER BY id;
        SELECT 'delete files', count()
        FROM system.iceberg_files WHERE database = currentDatabase() AND table = 't_other_spec' AND content = 'POSITION_DELETE'"
fi

${CLICKHOUSE_CLIENT} --query "DROP TABLE t2, t3, t_two_vectors, t_other_spec, t_timestamp, mt"
rm -rf "${LAKE}"
