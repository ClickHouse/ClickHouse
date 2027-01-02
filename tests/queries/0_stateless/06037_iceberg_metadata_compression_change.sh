#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# An external writer is free to publish the next metadata version under a codec the table was not
# opened with. Reading it must follow the file, and compaction must write what it read.
# https://github.com/ClickHouse/ClickHouse/issues/137311

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP TABLE IF EXISTS ${TABLE};
        DROP TABLE IF EXISTS ${TABLE_MANIFESTS};
        DROP TABLE IF EXISTS ${TABLE_REVERSE}"
    rm -rf "${TABLE_PATH}" "${TABLE_MANIFESTS_PATH}" "${TABLE_REVERSE_PATH}"
}

# Publishes the metadata version after the newest one, under the codec given as the second argument,
# the way an external writer would.
publish_under_codec()
{
    python3 - "$1" "$2" <<'PUBLISH'
import gzip
import json
import pathlib
import re
import sys

metadata_dir = pathlib.Path(sys.argv[1]) / "metadata"
codec = sys.argv[2]

newest = max(metadata_dir.glob("v*.metadata.json"), key=lambda p: int(re.match(r"v(\d+)", p.name).group(1)))
version = int(re.match(r"v(\d+)", newest.name).group(1))
raw = newest.read_bytes()
if re.search(r"\.[a-z0-9]+\.metadata\.json$", newest.name):
    raw = gzip.decompress(raw)
metadata = json.loads(raw)
metadata["last-updated-ms"] += 1

if codec == "plain":
    (metadata_dir / f"v{version + 1}.metadata.json").write_bytes(json.dumps(metadata).encode())
else:
    (metadata_dir / f"v{version + 1}.{codec}.metadata.json").write_bytes(gzip.compress(json.dumps(metadata).encode()))
PUBLISH
}

# Prints the codec of the newest metadata version of a table, read from its file name and verified
# by decompressing it.
newest_metadata_codec()
{
    python3 - "$1" <<'CODEC'
import gzip
import json
import pathlib
import re
import sys

newest = max(
    (pathlib.Path(sys.argv[1]) / "metadata").glob("v*.metadata.json"),
    key=lambda p: int(re.match(r"v(\d+)", p.name).group(1)),
)
if re.search(r"\.[a-z0-9]+\.metadata\.json$", newest.name):
    metadata = json.loads(gzip.decompress(newest.read_bytes()))
    print(f"{newest.name} gzip format-version={metadata['format-version']}")
else:
    print(f"{newest.name} plain")
CODEC
}

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
TABLE_MANIFESTS="t_${CLICKHOUSE_DATABASE}_manifests_${RANDOM}"
TABLE_MANIFESTS_PATH="${USER_FILES_PATH}/${TABLE_MANIFESTS}/"
TABLE_REVERSE="t_${CLICKHOUSE_DATABASE}_reverse_${RANDOM}"
TABLE_REVERSE_PATH="${USER_FILES_PATH}/${TABLE_REVERSE}/"
trap cleanup EXIT

echo "--- data compaction follows the codec of the file"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (id Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS iceberg_format_version = 2,
             allow_experimental_iceberg_compaction = 1,
             iceberg_compaction_delay_bias = 86400
"

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query \
    "INSERT INTO ${TABLE} VALUES (1), (2), (3)"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --mutations_sync=2 --query \
    "ALTER TABLE ${TABLE} DELETE WHERE id = 1"

${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"

# The table is opened without `iceberg_metadata_compression_method`, so its metadata is plain JSON.
publish_under_codec "${TABLE_PATH}" gz

# The table object that was opened before the codec change resolves the new version and decodes it.
${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"
# A reader that opens the table now, without the metadata cache, sees the same thing.
${CLICKHOUSE_CLIENT} --query "
    SELECT arraySort(groupArray(id)) FROM icebergLocal('${TABLE_PATH}')
    SETTINGS use_iceberg_metadata_files_cache = 0
"

# Compaction commits the consolidated metadata under the codec of the file it consolidates,
# which is now the gzip-compressed one the external writer published.
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}"

# The Cloud build routes `OPTIMIZE TABLE` through a background path, which keeps the position delete file.
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")

# The delete files of the current snapshot. The replaced ones stay on storage for the earlier snapshots.
count_delete_files()
{
    if [[ "${IS_CLOUD}" = "1" ]]; then
        echo 0
    else
        ${CLICKHOUSE_CLIENT} --query "
            SELECT JSONExtractString(snapshot, 'summary', 'total-delete-files')
            FROM file('${TABLE_PATH}metadata/v5.gz.metadata.json', JSONAsString, 'json String', 'gzip')
            ARRAY JOIN JSONExtractArrayRaw(json, 'snapshots') AS snapshot
            WHERE JSONExtractInt(snapshot, 'snapshot-id') = JSONExtractInt(json, 'current-snapshot-id')
        "
    fi
}

# Cloud can return from `OPTIMIZE TABLE` before the compaction is visible.
for ((attempt = 0; attempt < 30; ++attempt)); do
    if [ "$(newest_metadata_codec "${TABLE_PATH}")" = "v5.gz.metadata.json gzip format-version=2" ] \
        && [[ "$(count_delete_files)" -eq 0 ]]; then
        break
    fi
    sleep 1
done

newest_metadata_codec "${TABLE_PATH}"
count_delete_files
${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"

echo "--- manifest compaction follows the codec of the file"
# Two manifests, then an external writer publishes the next version gzip-compressed.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE_MANIFESTS} (id Int64)
    ENGINE = IcebergLocal('${TABLE_MANIFESTS_PATH}', 'Parquet')
    SETTINGS iceberg_format_version = 2,
             allow_experimental_iceberg_compaction = 1
"
for values in "(1), (2)" "(3), (4)"; do
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --max_insert_threads=1 \
        --query "INSERT INTO ${TABLE_MANIFESTS} VALUES ${values}"
done
publish_under_codec "${TABLE_MANIFESTS_PATH}" gz

${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query \
    "OPTIMIZE TABLE ${TABLE_MANIFESTS} MANIFEST SETTINGS iceberg_manifest_min_count_to_compact = 1"

newest_metadata_codec "${TABLE_MANIFESTS_PATH}"
${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE_MANIFESTS}"

echo "--- a gzip table reads a plain metadata file"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE_REVERSE} (id Int64)
    ENGINE = IcebergLocal('${TABLE_REVERSE_PATH}', 'Parquet')
    SETTINGS iceberg_format_version = 2,
             iceberg_metadata_compression_method = 'gzip'
"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE_REVERSE} VALUES (1), (2)"
publish_under_codec "${TABLE_REVERSE_PATH}" plain

${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE_REVERSE}"
${CLICKHOUSE_CLIENT} --query "
    SELECT arraySort(groupArray(id)) FROM icebergLocal('${TABLE_REVERSE_PATH}')
    SETTINGS use_iceberg_metadata_files_cache = 0
"