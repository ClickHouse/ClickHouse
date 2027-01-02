#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Paimon table engine and the Avro format are not in the fasttest build.

# Two rules of collectDataFilesFromManifests, PaimonMetadata.cpp:
#  * a snapshot that names no base manifest list contributes no base data files, so the read
#    succeeds and returns the delta files alone (PaimonMetadata.cpp:1308, and getManifestList
#    returns an empty manifest list for an empty path, PaimonMetadata.cpp:610);
#  * a data file is read once even when two manifest entries name it. Paimon's entry identity
#    covers the level, the extra files and the embedded index besides the file name, because a
#    compaction re-adds a file under the same name at another level and a file index rewrite at
#    the same level (PaimonMetadata.cpp:92-93, getManifestEntryIdentifier). Two such entries
#    resolve to one path, which is deduplicated separately (PaimonMetadata.cpp:1423).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_manifest_collection"
rm -rf "${BASE_DIR}"

MANIFEST_LIST_SCHEMA="_FILE_NAME String, _FILE_SIZE Int64, _NUM_ADDED_FILES Int64, _NUM_DELETED_FILES Int64,
    _PARTITION_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)), _SCHEMA_ID Int64"

MANIFEST_SCHEMA="_KIND Int32, _PARTITION String, _BUCKET Int32, _TOTAL_BUCKETS Int32,
    _FILE Tuple(_FILE_NAME String, _FILE_SIZE Int64, _ROW_COUNT Int64, _MIN_KEY String, _MAX_KEY String,
        _KEY_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)),
        _VALUE_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)),
        _MIN_SEQUENCE_NUMBER Int64, _MAX_SEQUENCE_NUMBER Int64, _SCHEMA_ID Int64, _LEVEL Int32,
        _EXTRA_FILES Array(String), _CREATION_TIME Nullable(DateTime64(6)), _DELETE_ROW_COUNT Nullable(Int64),
        _EMBEDDED_FILE_INDEX Nullable(String), _FILE_SOURCE Nullable(Int8), _VALUE_STATS_COLS Array(Int64))"

# $1 - table name, $2 - baseManifestList of snapshot-1, $3 - deltaManifestList of snapshot-1.
# One unpartitioned column, no primary key, and one Parquet data file holding one row.
create_table()
{
    local dir="${BASE_DIR}/$1"
    mkdir -p "${dir}/schema" "${dir}/snapshot" "${dir}/manifest" "${dir}/bucket-0"
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION file('${dir}/bucket-0/data.parquet', 'Parquet', 'data String')
        VALUES ('one_row_of_$1')"
    echo '{"version":3,"id":0,"highestFieldId":0,"partitionKeys":[],"primaryKeys":[],"options":{},"timeMillis":0,"fields":[{"id":0,"name":"data","type":"STRING NOT NULL"}]}' > "${dir}/schema/schema-0"
    echo -n '1' > "${dir}/snapshot/LATEST"
    echo '{"id":1,"schemaId":0,"baseManifestList":"'"$2"'","deltaManifestList":"'"$3"'","commitUser":"test","commitIdentifier":0,"commitKind":"APPEND","timeMillis":0}' > "${dir}/snapshot/snapshot-1"
}

# $1 - table name, $2 - manifest list file to write, $3 - manifest file it names,
# $4 - level of the single ADD entry of that manifest, for bucket-0/data.parquet
add_manifest()
{
    local size
    size=$(wc -c < "${BASE_DIR}/$1/bucket-0/data.parquet")
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION file('${BASE_DIR}/$1/manifest/$2', 'Avro', '${MANIFEST_LIST_SCHEMA}')
        VALUES ('$3', 1, 1, 0, ('', '', [0]), 0)"
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION file('${BASE_DIR}/$1/manifest/$3', 'Avro', '${MANIFEST_SCHEMA}')
        VALUES (0, unhex('00000000'), 0, 1,
            ('data.parquet', ${size}, 1, '', '', ('', '', [0]), ('', '', [0]), 0, 0, 0, $4, [], NULL, NULL, NULL, NULL, []))"
}

# The row count tells how many data files were collected: the file holds exactly one row.
read_table()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT count(), min(data) FROM paimonLocal('${BASE_DIR}/$1', 'Parquet', 'data String')"
}

# An empty baseManifestList: the delta manifest list alone contributes the one data file.
create_table empty_base '' 'manifest-list-delta'
add_manifest empty_base 'manifest-list-delta' 'manifest-delta' 0
read_table empty_base

# The base manifest lists bucket-0/data.parquet at level 1 and the delta manifest lists it at level 0.
# The two entries differ in their identity but name one file, which is read once.
create_table relevelled 'manifest-list-base' 'manifest-list-delta'
add_manifest relevelled 'manifest-list-base' 'manifest-base' 1
add_manifest relevelled 'manifest-list-delta' 'manifest-delta' 0
read_table relevelled

rm -rf "${BASE_DIR}"
