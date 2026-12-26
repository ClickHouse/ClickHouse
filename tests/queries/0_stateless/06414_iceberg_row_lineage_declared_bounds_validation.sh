#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.

# A manifest's declared `_row_id` bounds may be used to skip a data file only when both bounds are there and
# both decode as the column's type. Every manifest metric map is optional, so a column id can appear in one
# bounds map and not in the other (https://iceberg.apache.org/spec/#manifests), and a bound written while the
# column was an `int` is narrower than the `long` it is read as now, so a reader meets both shapes. The
# declared null count decides the rest: a file whose lineage column stores NULL in some rows serves those rows
# from the inherited block `first_row_id` + position (https://iceberg.apache.org/spec/#row-lineage), which the
# declared bounds do not cover.
#
# `data_iceberg/tileverse/iceberg-row-lineage/materialized` comes from the parquetry test kit (Apache-2.0),
# tileverse-io/parquetry@fba9d4db27f93fd7e21f2dd121bd81f40646347e, `internal/parquetry-testkit/src/main/resources`.
# Its second data file holds the ids 5..9 (`first_row_id` 5, inherited from the manifest list) and stores
# `_row_id` [NULL, 1001, NULL, 1003, NULL]; its manifest declares the bounds [1001, 1003] and 3 nulls for the
# column. The first file declares no bounds for it and is therefore read by every query below.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The fixture is read-only and the manifest of one of its two data files is rewritten below, so the tree is
# copied whole. Its metadata names every file under the table's own location, which the reader resolves
# against the path given to `icebergLocal`.
WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK}"
mkdir -p "${WORK}"
cp -r "${CUR_DIR}/data_iceberg/tileverse/iceberg-row-lineage" "${WORK}/"

TABLE="${WORK}/iceberg-row-lineage/materialized"
MANIFEST="${TABLE}/metadata/e8e01139-ea5e-44a8-b10d-82ceed797978-m0.avro"
cp "${MANIFEST}" "${WORK}/original-m0.avro"

RID=2147483540  # `_row_id`, a reserved field id of the Iceberg spec.
# A randomized `use_iceberg_partition_pruning = 0` would read every file and hide the effect; the manifest is
# rewritten under a path this process may already have read.
SETTINGS="SETTINGS use_iceberg_partition_pruning = 1, use_iceberg_metadata_files_cache = 0"

# Rewrites the manifest of the second data file with the four metric maps replaced by the given expressions,
# keeping the Avro schema and every other field of the fixture, and prints what the rewritten manifest makes
# of a filter on `_row_id`. The counter is read in its own process so that it covers one query only.
# Usage: variant <label> <column_sizes> <value_counts> <null_value_counts> <lower_bounds> <upper_bounds>
variant()
{
    rm -f "${MANIFEST}"
    ${CLICKHOUSE_LOCAL} --query "
        INSERT INTO FUNCTION file('${MANIFEST}', Avro) SELECT
            status, snapshot_id, sequence_number, file_sequence_number,
            CAST((data_file.content, data_file.file_path, data_file.file_format, data_file.partition,
                  data_file.record_count, data_file.file_size_in_bytes,
                  $2, $3, $4, data_file.nan_value_counts, $5, $6,
                  data_file.key_metadata, data_file.split_offsets, data_file.equality_ids,
                  data_file.sort_order_id, data_file.first_row_id, data_file.referenced_data_file,
                  data_file.content_offset, data_file.content_size_in_bytes),
                 toTypeName(data_file)) AS data_file
            FROM file('${WORK}/original-m0.avro', Avro);
        SELECT '$1', 'stored ids', count(), min(_row_id), max(_row_id)
            FROM icebergLocal('${TABLE}') WHERE _row_id >= 1001 ${SETTINGS};
        SELECT '$1', 'rows above the declared upper bound', count()
            FROM icebergLocal('${TABLE}') WHERE _row_id > 2000 ${SETTINGS};
        SELECT '$1', 'files skipped there', sum(value)
            FROM system.events WHERE event = 'IcebergMinMaxIndexPrunedFiles';
    "
    # 500 sits between the inherited block [5, 9] and the declared bounds [1001, 1003]: a file whose range
    # covers both is read, a file trusted to store a value of its own in every row is skipped.
    ${CLICKHOUSE_LOCAL} --query "
        SELECT '$1', 'rows between the inherited block and the declared bounds', count()
            FROM icebergLocal('${TABLE}') WHERE _row_id = 500 ${SETTINGS};
        SELECT '$1', 'files skipped there', sum(value)
            FROM system.events WHERE event = 'IcebergMinMaxIndexPrunedFiles';
    "
}

SIZES="data_file.column_sizes"
COUNTS="data_file.value_counts"
NULLS="data_file.null_value_counts"
LOWER="data_file.lower_bounds"
UPPER="data_file.upper_bounds"
# A bound of 4 bytes is what the writer of an `int` column left behind; the column is a `long` now.
CUT_LOWER="arrayMap(x -> if(x.1 = ${RID}, (x.1, substring(x.2, 1, 4)), x), ${LOWER})"
CUT_UPPER="arrayMap(x -> if(x.1 = ${RID}, (x.1, substring(x.2, 1, 4)), x), ${UPPER})"
ZERO_NULLS="arrayMap(x -> if(x.1 = ${RID}, (x.1, 0::Int64), x), ${NULLS})"
drop() { echo "arrayFilter(x -> x.1 != ${RID}, $1)"; }

# Both bounds, both decodable: the declared [1001, 1003] widened by the inherited block [5, 9].
variant 'as declared'      "${SIZES}" "${COUNTS}" "${NULLS}" "${LOWER}" "${UPPER}"
# One bound alone is not a range.
variant 'lower bound only' "${SIZES}" "${COUNTS}" "${NULLS}" "${LOWER}" "$(drop "${UPPER}")"
variant 'upper bound only' "${SIZES}" "${COUNTS}" "${NULLS}" "$(drop "${LOWER}")" "${UPPER}"
# A bound that does not decode as the column's type is ignored rather than padded.
variant 'truncated lower'  "${SIZES}" "${COUNTS}" "${NULLS}" "${CUT_LOWER}" "${UPPER}"
variant 'truncated upper'  "${SIZES}" "${COUNTS}" "${NULLS}" "${LOWER}" "${CUT_UPPER}"
# No metric at all for the column, and a null count that is merely absent: both leave the inherited block in.
variant 'no metrics'       "$(drop "${SIZES}")" "$(drop "${COUNTS}")" "$(drop "${NULLS}")" "${LOWER}" "${UPPER}"
variant 'no null count'    "${SIZES}" "${COUNTS}" "$(drop "${NULLS}")" "${LOWER}" "${UPPER}"
# A declared null count of 0 says every row stores a value of its own, so the declared bounds stand alone.
variant 'no nulls'         "${SIZES}" "${COUNTS}" "${ZERO_NULLS}" "${LOWER}" "${UPPER}"

rm -rf "${WORK}"
