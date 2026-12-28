#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Iceberg (Avro) support.

# Data files without field ids are read through the table property `schema.name-mapping.default`.
# `data_iceberg/name_mapping_import` was written by PyIceberg 0.11.1: `add_files` of `import_0.parquet` (nested
# fields under old names, list element named `item`) and `import_1.parquet` (`id` and `b` only), both without field
# ids, then an `append` (with field ids, `id` 4), then one metadata file per change of the mapping or the schema.
# `data_iceberg/name_mapping_partitioned` (PyIceberg 0.11.1, partitioned by `day(d)`): `add_files` of one file without
# field ids, then `d` removed from the mapping and put back, then `b` renamed to `b_old` and a new column `b` added, then
# an `append` (with field ids, `id` 4), the `add_files` snapshot expired and the schema of its manifest removed.
# `data_iceberg/name_mapping_struct_swap` (PyIceberg 0.11.1): `add_files` of one file without field ids with a struct
# `s` of two fields, then the names of the two fields swapped in the mapping.
# `data_iceberg/name_mapping_rewritten_manifest` (PyIceberg 0.11.1): `add_files` of one file without field ids, `b`
# renamed to `b_old` and a new `b` added, then a merging `append` that rewrites the manifest under the new schema and
# the `add_files` snapshot expired.
# `data_iceberg/name_mapping_two_level_list` (Spark 3.5.5, Iceberg 1.10.0): `add_files` of a file without field
# ids written by parquet-mr with a two-level list of a struct (`repeated group array`, as parquet-avro writes
# lists), then `l.element.a` renamed to `a_new`.
# `data_iceberg/name_mapping_two_level_list_single_field`: a table written by ClickHouse and then made what an import
# of a parquet-avro file leaves: the footer of its data file is rewritten without field ids and with the list `l` in
# the two-level layout whose repeated group is a struct of one field,
# `required group l (LIST) { repeated group array { optional int32 a; } }` (it has the same levels as the three-level
# layout with a required element, so the pages are kept), `schema.name-mapping.default` is added (`v3`), and then
# `l.element.a` is renamed to `a_new` (`v4`).
# `data_iceberg/name_mapping_geo` (PyIceberg 0.11.1): `add_files` of one GeoParquet file without field ids, a row
# group per row, with points `g1` and `g2` and their `covering.bbox` columns, then the names of `g1_xmin` and
# `g1_ymin` swapped by renames, then the names of `g1` and `g2`, then `g2_xmax` renamed and a second such file added.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The path of the table is relative, so the queries run from the directory containing it.
cd "$CUR_DIR/data_iceberg" || exit 1

# T <metadata version> [<format> [<path>]]: the table at that version.
function T()
{
    local metadata
    metadata=$(cd "$CUR_DIR/data_iceberg/name_mapping_import/metadata" && ls "$1"-*.metadata.json)
    echo "icebergLocal('${3:-name_mapping_import}', ${2:+'$2', }SETTINGS iceberg_metadata_file_path = 'metadata/$metadata')"
}

# P <metadata version>: the partitioned table at that version.
function P()
{
    local metadata
    metadata=$(cd "$CUR_DIR/data_iceberg/name_mapping_partitioned/metadata" && ls "$1"-*.metadata.json)
    echo "icebergLocal('name_mapping_partitioned', SETTINGS iceberg_metadata_file_path = 'metadata/$metadata')"
}

# S <metadata version>: the table with a struct at that version.
function S()
{
    local metadata
    metadata=$(cd "$CUR_DIR/data_iceberg/name_mapping_struct_swap/metadata" && ls "$1"-*.metadata.json)
    echo "icebergLocal('name_mapping_struct_swap', SETTINGS iceberg_metadata_file_path = 'metadata/$metadata')"
}

# R <metadata version>: the table with the rewritten manifest at that version.
function R()
{
    local metadata
    metadata=$(cd "$CUR_DIR/data_iceberg/name_mapping_rewritten_manifest/metadata" && ls "$1"-*.metadata.json)
    echo "icebergLocal('name_mapping_rewritten_manifest', SETTINGS iceberg_metadata_file_path = 'metadata/$metadata')"
}

# L <metadata version>: the table with a two-level list at that version.
function L()
{
    echo "icebergLocal('name_mapping_two_level_list', SETTINGS iceberg_metadata_file_path = 'metadata/v$1.metadata.json')"
}

# L1 <metadata version>: the table with a two-level list of a one-field struct at that version.
function L1()
{
    echo "icebergLocal('name_mapping_two_level_list_single_field', SETTINGS iceberg_metadata_file_path = 'metadata/v$1.metadata.json')"
}

# G <metadata version>: the GeoParquet table at that version.
function G()
{
    local metadata
    metadata=$(cd "$CUR_DIR/data_iceberg/name_mapping_geo/metadata" && ls "$1"-*.metadata.json)
    echo "icebergLocal('name_mapping_geo', SETTINGS iceberg_metadata_file_path = 'metadata/$metadata')"
}

V_BOTH=00004             # all fields mapped, `x`, `a`, `v` also under their old names
V_UNMAPPED_B=00005       # `b` is not in the mapping
V_B_NAMELESS=00006       # `b` is in the mapping with `names: []`
V_EMPTY=00007            # the mapping is empty
V_RENAMED=00009          # `b` renamed to `b2`
V_RENAMED_UNMAPPED=00010 # `b2` is not in the mapping
V_DROPPED_MAPPED=00012   # `b2` dropped, still in the mapping
V_DROPPED_UNMAPPED=00013 # `b2` dropped, not in the mapping
V_BAD=00014              # `names` is not an array
SNAPSHOT_WITH_B=7321918627603401030
V_P_MAPPED=00001         # all fields mapped
V_P_UNMAPPED_D=00002     # `d` is not in the mapping
V_P_REASSIGNED=00005     # `b` renamed to `b_old`, the name `b` given to a new column
V_P_CLEANED=00008        # the schema of the manifest of the file without field ids removed
V_S_MAPPED=00001         # all fields mapped
V_S_SWAPPED=00002        # the names of the fields of `s` swapped
V_R_REWRITTEN=00006      # `b` renamed to `b_old`, `b` added, the manifest rewritten, the add_files snapshot expired
V_G_MAPPED=00001         # all fields mapped
V_G_BBOX_SWAPPED=00004   # the names of `g1_xmin` and `g1_ymin` swapped
V_G_POINTS_SWAPPED=00007 # then the names of `g1` and `g2` swapped
V_G_ADDED=00009          # then `g2_xmax` renamed to `g2_xmax_new` and a file with these names added
AROUND_10_20="[(9., 19.), (11., 19.), (11., 21.), (9., 21.)]"

LAZY="query_plan_optimize_lazy_materialization = 1, query_plan_optimize_lazy_materialization_for_object_storage = 1"
RUNTIME_FILTER="join_algorithm = 'hash', query_plan_join_swap_table = 0, enable_join_runtime_filters = 1, \
enable_join_runtime_filters_index_analysis = 1, use_join_runtime_filters_for_iceberg_pruning = 1, use_iceberg_partition_pruning = 1, \
join_runtime_filter_min_probe_rows = 0"

$CLICKHOUSE_LOCAL -q "
SELECT 'struct, list and map fields';
SELECT id, b, s.x, l, m FROM $(T $V_BOTH) ORDER BY id;
SELECT id, l.a, l.c FROM $(T $V_BOTH) ORDER BY id;
SELECT count() FROM $(T $V_BOTH) WHERE has(l.a, 3);
SELECT 'not in the mapping';
SELECT id, b FROM $(T $V_UNMAPPED_B) ORDER BY id;
SELECT 'empty mapping';
SELECT count(), countIf(id IS NULL), countIf(b IS NULL) FROM $(T $V_EMPTY);
SELECT 'renamed';
SELECT id, b2 FROM $(T $V_RENAMED) ORDER BY id;
SELECT 'renamed, not in the mapping';
SELECT id, b2 FROM $(T $V_RENAMED_UNMAPPED) ORDER BY id;
SELECT 'dropped, in the mapping';
SELECT id, b FROM $(T $V_DROPPED_MAPPED) ORDER BY id SETTINGS iceberg_snapshot_id = $SNAPSHOT_WITH_B;
SELECT 'dropped, not in the mapping';
SELECT id, b FROM $(T $V_DROPPED_UNMAPPED) ORDER BY id SETTINGS iceberg_snapshot_id = $SNAPSHOT_WITH_B;
SELECT 'lazy materialization';
SELECT id, b FROM $(T $V_UNMAPPED_B) ORDER BY id LIMIT 2 SETTINGS $LAZY;
SELECT count() FROM (EXPLAIN SELECT id, b FROM $(T $V_UNMAPPED_B) ORDER BY id LIMIT 2 SETTINGS $LAZY) WHERE explain LIKE '%LazilyReadFromObjectStorage%';
SELECT 'table format ORC';
SELECT id, b FROM $(T $V_UNMAPPED_B ORC) ORDER BY id;
SELECT id, b FROM $(T $V_UNMAPPED_B ORC) ORDER BY id LIMIT 2 SETTINGS $LAZY;
SELECT count() FROM (EXPLAIN SELECT id, b FROM $(T $V_UNMAPPED_B ORC) ORDER BY id LIMIT 2 SETTINGS $LAZY) WHERE explain LIKE '%LazilyReadFromObjectStorage%';
SELECT 'manifest statistics';
SELECT count() FROM $(T $V_UNMAPPED_B) WHERE b IS NULL SETTINGS use_query_condition_cache = 0;
SELECT count() FROM $(T $V_BOTH) WHERE b > 55 SETTINGS use_query_condition_cache = 0;
SELECT 'names: []';
SELECT count(), countIf(b IS NULL) FROM $(T $V_B_NAMELESS);
SELECT count() FROM $(T $V_B_NAMELESS) WHERE b IS NULL SETTINGS use_query_condition_cache = 0;
SELECT 'partition values';
SELECT count() FROM $(P $V_P_MAPPED) WHERE d IS NULL SETTINGS use_query_condition_cache = 0;
SELECT count(), countIf(d IS NULL) FROM $(P $V_P_UNMAPPED_D);
SELECT count() FROM $(P $V_P_UNMAPPED_D) WHERE d IS NULL SETTINGS use_query_condition_cache = 0;
SELECT count() FROM $(P $V_P_UNMAPPED_D) WHERE icebergDay(d) IS NULL SETTINGS use_query_condition_cache = 0;
SELECT min(d), max(d), count(d) FROM $(P $V_P_MAPPED);
SELECT min(d), max(d), count(d) FROM $(P $V_P_UNMAPPED_D);
SELECT 'name given to a new column';
SELECT id, b_old FROM $(P $V_P_REASSIGNED) ORDER BY id;
SELECT count() FROM $(P $V_P_REASSIGNED) WHERE b_old IS NULL SETTINGS use_query_condition_cache = 0;
SELECT min(b_old), max(b_old), count(b_old) FROM $(P $V_P_REASSIGNED);
SELECT 'import-time schema removed';
SELECT id, b_old FROM $(P $V_P_CLEANED) ORDER BY id;
SELECT count() FROM $(P $V_P_CLEANED) WHERE b_old IS NULL SETTINGS use_query_condition_cache = 0;
SELECT min(b_old), max(b_old), count(b_old) FROM $(P $V_P_CLEANED);
SELECT 'rewritten manifest';
SELECT id, b_old FROM $(R $V_R_REWRITTEN) ORDER BY id;
SELECT count() FROM $(R $V_R_REWRITTEN) WHERE b_old IS NULL SETTINGS use_query_condition_cache = 0;
SELECT 'two-level list';
SELECT id, l FROM $(L 3) ORDER BY id;
SELECT id, l.c FROM $(L 3) ORDER BY id;
SELECT id, l FROM $(L 4) ORDER BY id;
SELECT 'two-level list of a one-field struct';
SELECT toTypeName(l) FROM $(L1 3) LIMIT 1 SETTINGS print_pretty_type_names = 0;
SELECT id, l FROM $(L1 3) ORDER BY id;
SELECT id, l.a FROM $(L1 3) ORDER BY id;
SELECT id, l FROM $(L1 4) ORDER BY id;
SELECT id, l.a_new FROM $(L1 4) ORDER BY id;
SELECT 'columns cache';
SELECT id, s FROM $(S $V_S_MAPPED) ORDER BY id SETTINGS use_columns_cache = 1;
SELECT count() > 0 FROM system.columns_cache WHERE database = '' AND column = 's';
SELECT id, s FROM $(S $V_S_SWAPPED) ORDER BY id SETTINGS use_columns_cache = 1;
SELECT 'GeoParquet covering';
SELECT id FROM $(G $V_G_MAPPED) WHERE pointInPolygon(g1, $AROUND_10_20);
SELECT id FROM $(G $V_G_BBOX_SWAPPED) WHERE pointInPolygon(g1, $AROUND_10_20);
SELECT id, g1_xmin, g1_ymin, g1_xmax, g1_ymax FROM $(G $V_G_BBOX_SWAPPED) WHERE pointInPolygon(g1, $AROUND_10_20);
SELECT id FROM $(G $V_G_POINTS_SWAPPED) WHERE pointInPolygon(g1, $AROUND_10_20);
SELECT id FROM $(G $V_G_ADDED) WHERE pointInPolygon(g2, $AROUND_10_20) ORDER BY id SETTINGS input_format_parquet_allow_missing_columns = 0;
"

# The query above prunes the data file of `id` 4 by its manifest statistics.
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 \
    -q "SELECT count() FROM $(T $V_BOTH) WHERE b > 55 SETTINGS use_query_condition_cache = 0" 2>&1 >/dev/null \
    | grep -oE 'IcebergMinMaxIndexPrunedFiles: [1-9][0-9]*' | sed 's/: .*/ > 0/'
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 \
    -q "SELECT count() FROM $(P $V_P_MAPPED) WHERE d IS NULL SETTINGS use_query_condition_cache = 0" 2>&1 >/dev/null \
    | grep -oE 'IcebergPartitionPrunedFiles: [1-9][0-9]*' | sed 's/: .*/ > 0/'
# With all fields mapped, `min`, `max` and `count` of a column are taken from the manifest statistics.
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 \
    -q "SELECT min(d), max(d), count(d) FROM $(P $V_P_MAPPED) FORMAT Null" 2>&1 >/dev/null \
    | grep -oE 'IcebergMinMaxOptimizationApplied: [1-9][0-9]*' | sed 's/: .*/ > 0/'
# The second read of the same mapping is served from the columns cache.
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 -q "
SELECT id, s FROM $(S $V_S_MAPPED) SETTINGS use_columns_cache = 1 FORMAT Null;
SELECT id, s FROM $(S $V_S_MAPPED) SETTINGS use_columns_cache = 1 FORMAT Null" 2>&1 >/dev/null \
    | grep -oE 'ColumnsCacheHits: [1-9][0-9]*' | sed 's/: .*/ > 0/'
# With the names kept, the query above prunes the row group of `id` 2 by its `covering.bbox` statistics.
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 \
    -q "SELECT id FROM $(G $V_G_MAPPED) WHERE pointInPolygon(g1, $AROUND_10_20) FORMAT Null" 2>&1 >/dev/null \
    | grep -oE 'ParquetPrunedRowGroups: [1-9][0-9]*' | sed 's/: .*/ > 0/'

# A query condition cache entry written under one mapping is not used under another one. On the server, because
# `clickhouse-local` has no query condition cache.
echo 'query condition cache'
CACHE_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "$CACHE_DIR" "$WORK_DIR"' EXIT
rm -rf "$CACHE_DIR"
cp -r name_mapping_import "$CACHE_DIR"
for version in $V_BOTH $V_UNMAPPED_B
do
    $CLICKHOUSE_CLIENT --use_query_condition_cache=1 -q "SELECT count() FROM $(T "$version" "" "$CACHE_DIR") WHERE b IS NULL"
done

echo 'invalid mapping'
$CLICKHOUSE_LOCAL -q "SELECT * FROM $(T $V_BAD) FORMAT Null" 2>&1 | grep -o -m1 'Code: [0-9]*'

# Compaction reads the data files through the mapping and writes them with field ids. It runs only for a table with
# position deletes, and the table is copied without the later metadata files, so that `V_UNMAPPED_B` is current.
# It rewrites the data files that have deleted rows, here both files without field ids, and `expire_snapshots` removes
# the replaced files.
# The cloud build routes `OPTIMIZE` through a different code path, which starts background jobs that `clickhouse-local`
# has no executors for, so the compaction is not run there.
echo 'compaction'
if [ "$($CLICKHOUSE_LOCAL -q "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")" = 1 ]
then
    printf '0\n1\t\\N\n2\t\\N\n4\t40\n5\t\\N\n'
else
    rm -rf "$WORK_DIR"
    mkdir -p "$WORK_DIR/t/metadata"
    cp -r name_mapping_import/data "$WORK_DIR/t/"
    cp name_mapping_import/metadata/*.avro "$WORK_DIR/t/metadata/"
    # The ClickHouse writer names metadata files `v<N>.metadata.json`, and refuses to commit to a table with both schemes.
    for i in $(seq 0 $((10#$V_UNMAPPED_B)))
    do
        cp name_mapping_import/metadata/"$(printf '%05d' "$i")"-*.metadata.json "$WORK_DIR/t/metadata/v$((i + 1)).metadata.json"
    done
    cd "$WORK_DIR" || exit 1
    $CLICKHOUSE_LOCAL -q "
    CREATE TABLE t ENGINE = IcebergLocal('$WORK_DIR/t/', 'Parquet');
    ALTER TABLE t DELETE WHERE id IN (3, 6) SETTINGS allow_insert_into_iceberg = 1, mutations_sync = 2;
    OPTIMIZE TABLE t SETTINGS allow_experimental_iceberg_compaction = 1;
    ALTER TABLE t EXECUTE expire_snapshots(retain_last = 1, retention_period = '1ms')
        SETTINGS allow_insert_into_iceberg = 1, allow_experimental_expire_snapshots = 1 FORMAT Null;
    "
    # The two data files written by the compaction, and the one with field ids (`id` 4).
    $CLICKHOUSE_LOCAL -q "
    SELECT count() FROM file('$WORK_DIR/t/data/*.parquet') WHERE _file LIKE 'import%';
    SELECT id, b FROM file('$WORK_DIR/t/data/*.parquet') ORDER BY id;
    "
fi

# Three metadata files on top of `V_BOTH`, written the way other engines write them: `n`, `s.z` and `l.d` added with an
# `initial-default`, with the data files read under that schema (as after their manifest is rewritten under it), the
# names of `id` and `b` swapped in the mapping (the JOIN runtime filter must not prune by the manifest bounds of `id`),
# and the field ids of the mapping numbered depth-first.
# And two for the check of the mapping against the schemas: a new column that is a chain of nested structs with two
# names per field, and a second entry with the field id of `s` in the mapping.
# And six with a field of a data file that is not in the table, but has field ids of the table in it: five with an
# entry of the mapping without `field-id` that has entries with field ids in it, one with other field ids of `s`, `l` and `m`.
echo 'initial-default'
cd "$CUR_DIR/data_iceberg" || exit 1
rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"
cp -r name_mapping_import "$WORK_DIR/"
python3 - "$WORK_DIR/name_mapping_import/metadata" <<'PY'
import copy, glob, json, os, sys
metadata_dir = sys.argv[1]
with open(glob.glob(os.path.join(metadata_dir, "00004-*.metadata.json"))[0]) as f:
    base = json.load(f)
mapping = json.loads(base["properties"]["schema.name-mapping.default"])

metadata = copy.deepcopy(base)
schema = copy.deepcopy(metadata["schemas"][0])
schema["schema-id"] = 1
schema["fields"].append({"id": 13, "name": "n", "type": "int", "required": False, "initial-default": 7})
next(f for f in schema["fields"] if f["name"] == "s")["type"]["fields"].append(
    {"id": 14, "name": "z", "type": "int", "required": False, "initial-default": 8})
next(f for f in schema["fields"] if f["name"] == "l")["type"]["element"]["fields"].append(
    {"id": 15, "name": "d", "type": "int", "required": False, "initial-default": 9})
metadata["schemas"].append(schema)
metadata["current-schema-id"] = 1
metadata["last-column-id"] = 15
for snapshot in metadata["snapshots"]:
    snapshot["schema-id"] = 1
defaults_mapping = copy.deepcopy(mapping)
defaults_mapping.append({"names": ["n"], "field-id": 13})
next(f for f in defaults_mapping if f["field-id"] == 3)["fields"].append({"names": ["z"], "field-id": 14})
next(f for f in defaults_mapping if f["field-id"] == 4)["fields"][0]["fields"].append({"names": ["d"], "field-id": 15})
metadata["properties"]["schema.name-mapping.default"] = json.dumps(defaults_mapping)
with open(os.path.join(metadata_dir, "00015-initial-default.metadata.json"), "w") as f:
    json.dump(metadata, f)

metadata = copy.deepcopy(base)
for f in mapping:
    if f["field-id"] in (1, 2):
        f["names"] = ["b"] if f["field-id"] == 1 else ["id"]
metadata["properties"]["schema.name-mapping.default"] = json.dumps(mapping)
with open(os.path.join(metadata_dir, "00016-swapped.metadata.json"), "w") as f:
    json.dump(metadata, f)

def number_depth_first(fields, next_id):
    for field in fields:
        field["field-id"] = next_id[0]
        next_id[0] += 1
        number_depth_first(field.get("fields", []), next_id)
metadata = copy.deepcopy(base)
depth_first_mapping = json.loads(base["properties"]["schema.name-mapping.default"])
number_depth_first(depth_first_mapping, [1])
metadata["properties"]["schema.name-mapping.default"] = json.dumps(depth_first_mapping)
with open(os.path.join(metadata_dir, "00017-depth-first.metadata.json"), "w") as f:
    json.dump(metadata, f)

# A new column `deep`: a chain of 40 nested structs. Every field of the chain has two names in the mapping.
metadata = copy.deepcopy(base)
deep_type = "long"
deep_mapping = []
for field_id in range(53, 12, -1):
    name = "deep" if field_id == 13 else "f"
    entry = {"names": [name, name + "_old"], "field-id": field_id}
    if deep_mapping:
        entry["fields"] = deep_mapping
    deep_mapping = [entry]
    deep_field = {"id": field_id, "name": name, "type": deep_type, "required": False}
    deep_type = {"type": "struct", "fields": [deep_field]}
schema = copy.deepcopy(metadata["schemas"][0])
schema["schema-id"] = 1
schema["fields"].append(deep_field)
metadata["schemas"].append(schema)
metadata["current-schema-id"] = 1
metadata["last-column-id"] = 53
metadata["properties"]["schema.name-mapping.default"] = json.dumps(
    json.loads(base["properties"]["schema.name-mapping.default"]) + deep_mapping)
with open(os.path.join(metadata_dir, "00018-deep-chain.metadata.json"), "w") as f:
    json.dump(metadata, f)

# A second entry with the field id of `s`, with its own nested fields: the field id of `b` is in it.
metadata = copy.deepcopy(base)
two_entries_mapping = json.loads(base["properties"]["schema.name-mapping.default"])
two_entries_mapping.append({"names": ["s_old"], "field-id": 3, "fields": [{"names": ["y"], "field-id": 2}]})
metadata["properties"]["schema.name-mapping.default"] = json.dumps(two_entries_mapping)
with open(os.path.join(metadata_dir, "00019-two-entries.metadata.json"), "w") as f:
    json.dump(metadata, f)

# The entry of `s`, of `l`, of `m`, of the element of `l` or of the value of `m` without its `field-id`, the entries in it kept.
def entry_with_id(fields, field_id):
    return next(f for f in fields if f.get("field-id") == field_id)
for name, path in (("s", [3]), ("l", [4]), ("m", [5]), ("element", [4, 7]), ("value", [5, 11])):
    metadata = copy.deepcopy(base)
    no_id_mapping = json.loads(base["properties"]["schema.name-mapping.default"])
    fields = no_id_mapping
    for field_id in path[:-1]:
        fields = entry_with_id(fields, field_id)["fields"]
    del entry_with_id(fields, path[-1])["field-id"]
    metadata["properties"]["schema.name-mapping.default"] = json.dumps(no_id_mapping)
    with open(os.path.join(metadata_dir, f"00020-no-id-{name}.metadata.json"), "w") as f:
        json.dump(metadata, f)

# The field ids of `s`, `l` and `m` replaced in the schema and in the mapping: the data file with field ids (`id` 4) has
# the three under field ids that are not in the schema, and the fields in them under field ids that are.
metadata = copy.deepcopy(base)
other_ids_mapping = json.loads(base["properties"]["schema.name-mapping.default"])
for field_id, other_id in ((3, 13), (4, 14), (5, 15)):
    next(f for f in metadata["schemas"][0]["fields"] if f["id"] == field_id)["id"] = other_id
    entry_with_id(other_ids_mapping, field_id)["field-id"] = other_id
metadata["last-column-id"] = 15
metadata["properties"]["schema.name-mapping.default"] = json.dumps(other_ids_mapping)
with open(os.path.join(metadata_dir, "00021-other-ids.metadata.json"), "w") as f:
    json.dump(metadata, f)
PY
cd "$WORK_DIR" || exit 1
DEFAULTS="icebergLocal('name_mapping_import', SETTINGS iceberg_metadata_file_path = 'metadata/00015-initial-default.metadata.json')"
$CLICKHOUSE_LOCAL -q "
SELECT id, n, s.z, l FROM $DEFAULTS ORDER BY id;
SELECT id, l.d FROM $DEFAULTS ORDER BY id;
SELECT id FROM $DEFAULTS WHERE has(l.d, 9) ORDER BY id;
"
echo 'join runtime filter'
# With all fields mapped, the JOIN runtime filter prunes data files by the manifest bounds of `b`.
$CLICKHOUSE_LOCAL --print-profile-events --profile-events-delay-ms=-1 \
    -q "SELECT count() FROM $(T $V_BOTH) AS t INNER JOIN (SELECT 999 AS k) AS r ON t.b = r.k SETTINGS $RUNTIME_FILTER" 2>&1 >/dev/null \
    | grep -oE 'IcebergRuntimeFilterPrunedFiles: [1-9][0-9]*' | sed 's/: .*/ > 0/'
$CLICKHOUSE_LOCAL -q "
SELECT t.id, t.b FROM icebergLocal('name_mapping_import', SETTINGS iceberg_metadata_file_path = 'metadata/00016-swapped.metadata.json') AS t
INNER JOIN (SELECT 50 AS k) AS r ON t.id = r.k SETTINGS $RUNTIME_FILTER"

# The mapping of a Hive table migrated to Iceberg numbers the field ids depth-first, while its schema numbers them level
# by level. Such a mapping has field ids under other parents than the schema has (here the id of `l` in the schema is the
# one of `s.x` in the mapping), so it is not used: the columns are matched by their names, as without a mapping.
echo 'field ids under other parents'
$CLICKHOUSE_LOCAL -q "
SELECT id, b, s, l, m FROM icebergLocal('name_mapping_import', SETTINGS iceberg_metadata_file_path = 'metadata/00017-depth-first.metadata.json') ORDER BY id"

# The entries of the two names of a field share its nested fields, and these are checked once, not once per name: with
# two names on every level of a chain of 40 nested structs, checking them per name would take more than 2^40 steps. This
# passes by finishing. The data files do not have the column.
echo 'chain of structs with two names per level'
DEEP_LEAF="deep$(printf '.f%.0s' {1..40})"
$CLICKHOUSE_LOCAL -q "
SELECT count(), sum(id), countIf($DEEP_LEAF IS NULL)
FROM icebergLocal('name_mapping_import', SETTINGS iceberg_metadata_file_path = 'metadata/00018-deep-chain.metadata.json')"

# Two entries with one field id are not two names of one field: each has its own nested fields, and both are checked.
# Here the second entry of `s` has the field id of the top-level `b` in it, so the mapping is not used.
echo 'two entries with one field id'
$CLICKHOUSE_LOCAL -q "
SELECT id, s FROM icebergLocal('name_mapping_import', SETTINGS iceberg_metadata_file_path = 'metadata/00019-two-entries.metadata.json') ORDER BY id"

# A field of a data file that is not in the table has nothing in it that is in the table, whatever field ids are in it.
# Such a field is the one named by an entry of the mapping without `field-id` (then the entries in that entry are not
# used), and in a data file with field ids, the one whose field id is not in the schema.
# So a subcolumn read alone, the same subcolumn taken from the whole column, and the one read together with the whole
# column are equal: `NULL` or an empty array in the rows of that data file (`id` 1, 2 and 3 are read through the
# mapping, `id` 4 has field ids). A filter by the subcolumn sees these values, in `WHERE` and in `PREWHERE`.
# The element of a list and the value of a map that the mapping gives no field id are absent from the file as well:
# the list keeps its sizes and the map its keys, and every element and value is `NULL` (for a struct, the defaults of
# its fields). See also 06134_iceberg_name_mapping_list_map_members and
# 06135_iceberg_name_mapping_absent_list_map_members_subcolumns.
echo 'fields in a field that is not in the table'
for version in 00020-no-id-s 00020-no-id-l 00020-no-id-m 00020-no-id-element 00020-no-id-value 00021-other-ids
do
    NOT_IN_TABLE="icebergLocal('name_mapping_import', SETTINGS iceberg_metadata_file_path = 'metadata/$version.metadata.json')"
    case "$version" in
        *-s) FILTER="s.x IS NULL" ;;
        *-l) FILTER="empty(l.a)" ;;
        *-m) FILTER="empty(m.values.v)" ;;
        *-element) FILTER="has(l.a, NULL)" ;;
        *-value) FILTER="has(m.values.v, NULL)" ;;
        *) FILTER="s.x IS NULL AND empty(l.a)" ;;
    esac
    echo "$version"
    $CLICKHOUSE_LOCAL -q "
SELECT arraySort(groupArray((id, s.x, l.a, m.values.v))) FROM $NOT_IN_TABLE;
SELECT arraySort(groupArray((id, tupleElement(s, 'x'), tupleElement(l, 'a'), tupleElement(mapValues(m), 'v')))) FROM $NOT_IN_TABLE SETTINGS optimize_functions_to_subcolumns = 0;
SELECT arraySort(groupArray((id, s, s.x, l, l.a, m, m.values.v))) FROM $NOT_IN_TABLE;
SELECT arraySort(groupArray(id)) FROM $NOT_IN_TABLE WHERE $FILTER SETTINGS optimize_move_to_prewhere = 0;
SELECT arraySort(groupArray(id)) FROM $NOT_IN_TABLE WHERE $FILTER SETTINGS optimize_move_to_prewhere = 1;
"
done
