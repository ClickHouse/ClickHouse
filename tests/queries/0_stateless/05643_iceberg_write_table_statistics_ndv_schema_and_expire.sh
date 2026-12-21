#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option) and DataSketches
# Statistics after schema changes and of nested and ORC columns; expire_snapshots of statistics in deletion vector files.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05620_iceberg_write_table_statistics_ndv.lib
. "$CUR_DIR"/05620_iceberg_write_table_statistics_ndv.lib

echo "a column added to a table with rows gets the sketch of the new rows"
local_query "CREATE TABLE t_add (id Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_add/');
    INSERT INTO t_add SELECT number FROM numbers(1000);
    ALTER TABLE t_add ADD COLUMN c Nullable(Int32);
    INSERT INTO t_add SELECT number + 1000, number % 7 FROM numbers(1000);"
stats t_add "id c"

echo "a column added with an initial-default gets the sketch of the new rows and the default"
local_query "CREATE TABLE t_default (id Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_default/');
    INSERT INTO t_default SELECT number FROM numbers(1000);
    ALTER TABLE t_default ADD COLUMN c Nullable(Int32);"
# ClickHouse cannot add a field with a default: give the added field one, as another engine would.
python3 - "$(find "${WORK_DIR}/t_default/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)" <<'PYEOF'
import json, sys
path = sys.argv[1]
metadata = json.load(open(path))
schema = next(s for s in metadata['schemas'] if s['schema-id'] == metadata['current-schema-id'])
next(f for f in schema['fields'] if f['name'] == 'c')['initial-default'] = 5
json.dump(metadata, open(path, 'w'))
PYEOF
local_query "CREATE TABLE t_default ENGINE = IcebergLocal('${WORK_DIR}/t_default/');
    INSERT INTO t_default SELECT number + 1000, number % 3 FROM numbers(1000);"
stats t_default "id c"

echo "a column added before a commit that writes no rows gets the sketch of the rows inserted after it"
local_query "CREATE TABLE t_add_delete (id Int64) ENGINE = IcebergLocal('${WORK_DIR}/t_add_delete/');
    INSERT INTO t_add_delete SELECT number FROM numbers(1000);
    ALTER TABLE t_add_delete ADD COLUMN c Nullable(Int32);
    ALTER TABLE t_add_delete DELETE WHERE id < 10;
    INSERT INTO t_add_delete SELECT number + 1000, number % 7 FROM numbers(1000);"
stats t_add_delete "id c"

echo "a promoted column gets no sketch: its parent sketch hashes the narrower type"
local_query "CREATE TABLE t_promote (id Int64, n Int32) ENGINE = IcebergLocal('${WORK_DIR}/t_promote/');
    INSERT INTO t_promote SELECT number, number % 7 FROM numbers(1000);
    ALTER TABLE t_promote MODIFY COLUMN n Int64;
    INSERT INTO t_promote SELECT number + 1000, number % 7 FROM numbers(1000);"
stats t_promote "id n"

# $1: table. Removes the schema-id of its snapshots, as a writer that omits it does.
strip_schema_id()
{
    python3 - "$(find "${WORK_DIR}/$1/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)" <<'PYEOF'
import json, sys
path = sys.argv[1]
metadata = json.load(open(path))
for snapshot in metadata['snapshots']:
    snapshot.pop('schema-id', None)
json.dump(metadata, open(path, 'w'))
PYEOF
}

echo "a parent snapshot without a schema-id is not unioned: its columns may have been promoted since"
local_query "CREATE TABLE t_no_schema_id (id Int64, n Int32) ENGINE = IcebergLocal('${WORK_DIR}/t_no_schema_id/');
    INSERT INTO t_no_schema_id SELECT number, number % 7 FROM numbers(1000);"
strip_schema_id t_no_schema_id
local_query "CREATE TABLE t_no_schema_id ENGINE = IcebergLocal('${WORK_DIR}/t_no_schema_id/');
    ALTER TABLE t_no_schema_id MODIFY COLUMN n Int64;
    INSERT INTO t_no_schema_id SELECT number + 1000, number % 7 FROM numbers(1000);"
stats t_no_schema_id "id n"

echo "nor carried by a delete into a snapshot that has one"
local_query "CREATE TABLE t_no_schema_id_delete (id Int64, n Int32) ENGINE = IcebergLocal('${WORK_DIR}/t_no_schema_id_delete/');
    INSERT INTO t_no_schema_id_delete SELECT number, number % 7 FROM numbers(1000);"
strip_schema_id t_no_schema_id_delete
local_query "CREATE TABLE t_no_schema_id_delete ENGINE = IcebergLocal('${WORK_DIR}/t_no_schema_id_delete/');
    ALTER TABLE t_no_schema_id_delete MODIFY COLUMN n Int64;
    ALTER TABLE t_no_schema_id_delete DELETE WHERE id < 10;
    INSERT INTO t_no_schema_id_delete SELECT number + 1000, number % 7 FROM numbers(1000);"
stats t_no_schema_id_delete "id n"

echo "array, tuple and map columns get no sketch, the primitive columns beside them do"
local_query "CREATE TABLE t_nested (id Int64, a Array(Int32), t Tuple(x Int32, y String), m Map(String, Int32), s String)
    ENGINE = IcebergLocal('${WORK_DIR}/t_nested/');
    INSERT INTO t_nested SELECT number, [number % 3], (number % 5, toString(number)), map('k', number % 7), toString(number % 10) FROM numbers(1000);
    INSERT INTO t_nested SELECT number + 1000, [number % 3], (number % 5, toString(number)), map('k', number % 7), toString(number % 10 + 10) FROM numbers(1000);"
stats t_nested "id s"

echo "an ORC insert sketches the stored timestamps: ORC stores the ones between -1 and 0 seconds as the epoch"
local_query "CREATE TABLE t_orc (id Int64, ts DateTime64(6, 'UTC')) ENGINE = IcebergLocal('${WORK_DIR}/t_orc/', 'ORC');
    INSERT INTO t_orc SELECT number, fromUnixTimestamp64Micro(-1000000 + toInt64(number) * 250000) FROM numbers(5);"
stats t_orc "id ts"

echo "expire_snapshots keeps a statistics file that holds the deletion vectors of a retained snapshot, deletes one of an expired snapshot once"
cp -r "${CUR_DIR}/data_lake_corpus/iceberg/v3_deletion_vectors" "${WORK_DIR}/t_dv"
# Expired snapshots have statistics in a deletion vector file of the current snapshot (00000-72) and in one that
# only expired snapshots use (00000-66). The statistics paths spell the files differently from the manifests.
sed -i -E 's#"location":"([^"]*)"(.*)"statistics":\[\]#"location":"\1"\2"statistics":[{"snapshot-id":2372400231275045333,"statistics-path":"file://'"${WORK_DIR}"'/t_dv/data/00000-72-873ac898-d3c7-4528-9355-2cbed87bfd56-00001-deletes.puffin","file-size-in-bytes":1,"file-footer-size-in-bytes":1,"blob-metadata":[]},{"snapshot-id":4475287003289568582,"statistics-path":"file://'"${WORK_DIR}"'/t_dv/data/00000-66-796d5805-503b-4859-a495-3962d805056e-00001-deletes.puffin","file-size-in-bytes":1,"file-footer-size-in-bytes":1,"blob-metadata":[]}]#' \
    "${WORK_DIR}/t_dv/metadata/v5.metadata.json"
echo "injected statistics entries: $(grep -o '"statistics-path"' "${WORK_DIR}/t_dv/metadata/v5.metadata.json" | wc -l)"
run t_dv "ALTER TABLE t_dv EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1);" | grep -E 'position_delete|statistics|failed'
local_query "SELECT count() FROM icebergLocal('${WORK_DIR}/t_dv/')"

echo "expire_snapshots keeps a deletion vector file of an expired snapshot that holds the statistics of a retained snapshot"
cp -r "${CUR_DIR}/data_lake_corpus/iceberg/v3_deletion_vectors" "${WORK_DIR}/t_dv_stats"
# The current snapshot has statistics in the deletion vector file that only expired snapshots use (00000-66), spelled
# differently from the manifests.
sed -i -E 's#"location":"([^"]*)"(.*)"statistics":\[\]#"location":"\1"\2"statistics":[{"snapshot-id":4919572450537363904,"statistics-path":"file://'"${WORK_DIR}"'/t_dv_stats/data/00000-66-796d5805-503b-4859-a495-3962d805056e-00001-deletes.puffin","file-size-in-bytes":1,"file-footer-size-in-bytes":1,"blob-metadata":[]}]#' \
    "${WORK_DIR}/t_dv_stats/metadata/v5.metadata.json"
for dry_run in 1 0; do
    run t_dv_stats "ALTER TABLE t_dv_stats EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1, dry_run = ${dry_run});" \
        | grep -E 'position_delete|statistics|dry_run'
done
metadata=$(find "${WORK_DIR}/t_dv_stats/metadata/" -name '*.metadata.json' | sort -V | tail -n 1)
echo "statistics entries: $(local_query "SELECT length(JSONExtractArrayRaw(json, 'statistics')) FROM file('${metadata}', 'JSONAsString')")"
echo "statistics files: $(find "${WORK_DIR}/t_dv_stats/data/" -name '00000-66-*' | wc -l)"
