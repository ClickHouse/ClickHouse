#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `icebergLocal` needs the USE_AVRO build option.

# The Iceberg table specification (https://iceberg.apache.org/spec/#manifest-lists) requires every
# entry of a manifest list to carry `manifest_path`, `manifest_length` (the size of the manifest in
# bytes), `partition_spec_id` and `added_snapshot_id` in every format version. A manifest list that
# violates one of them must be refused, not read with a substituted value.
# The file counts (`added_files_count`, `existing_files_count`, `deleted_files_count`) are only
# optional in format version 1, so a v1 manifest list without them must still be read, and the rows
# of the table must be the same as with them.
# The table is `data_iceberg/void_partition_dropped_column` (format version 1, two manifests of one
# row each), with its manifest list rewritten field by field.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NAME="${CLICKHOUSE_DATABASE}_manifest_list"
DIR="${USER_FILES_PATH:?}/${NAME}"
ORIGINAL="${USER_FILES_PATH:?}/${NAME}_original.avro"
ML="snap-2011348865913312671-1-6a6f19d7-4d29-4fe1-9f6f-4cbaf3a20785.avro"

cleanup()
{
    rm -rf "${DIR}" "${ORIGINAL}"
}
cleanup
trap cleanup EXIT

cp -r "$CUR_DIR/data_iceberg/void_partition_dropped_column" "${DIR}"
cp "${DIR}/metadata/${ML}" "${ORIGINAL}"
# `table-uuid` is required only from format version 2. Without it the metadata files cache has no key
# for this table, so every read parses the rewritten manifest list again instead of a cached one.
python3 -c 'import json, sys; p = sys.argv[1]; m = json.load(open(p)); del m["table-uuid"]; json.dump(m, open(p, "w"))' \
    "${DIR}/metadata/v2.metadata.json"

# Replaces the manifest list of the table by `SELECT $1` from the saved original.
rewrite()
{
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${NAME}/metadata/${ML}', Avro)
        SELECT $1 FROM file('${NAME}_original.avro', Avro)
        SETTINGS engine_file_truncate_on_insert = 1"
}

# Reads the table with the metadata log level $1 and prints the rows it has.
read_rows()
{
    ${CLICKHOUSE_CLIENT} --iceberg_metadata_log_level "$1" --use_iceberg_metadata_files_cache 1 \
        --query "SELECT id FROM icebergLocal('${DIR}') ORDER BY id"
}

# Prints the name of the error code the read fails with.
read_error()
{
    read_rows "$1" 2>&1 >/dev/null | grep -o -m1 'ICEBERG_SPECIFICATION_VIOLATION'
}

echo "added_snapshot_id is null"
rewrite "* REPLACE (NULL::Nullable(Int64) AS added_snapshot_id)"
read_error none

echo "manifest_length is negative"
rewrite "* REPLACE (-1::Int64 AS manifest_length)"
read_error none

echo "partition_spec_id is missing"
rewrite "* EXCEPT (partition_spec_id)"
read_error none

echo "the file counts of format version 1 are optional"
rewrite "* EXCEPT (added_files_count) REPLACE (NULL::Nullable(Int32) AS existing_files_count)"
read_rows manifest_list_entry
