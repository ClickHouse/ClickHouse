#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# An external writer is free to publish the next metadata version under a codec the table was not
# opened with. Reading it must follow the file, and compaction must write what it read.
# https://github.com/ClickHouse/ClickHouse/issues/137311

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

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
# Publish the next version the way an external writer would: the same metadata, gzip-compressed.
python3 - "${TABLE_PATH}" <<'PUBLISH'
import gzip
import json
import pathlib
import re
import sys

metadata_dir = pathlib.Path(sys.argv[1]) / "metadata"
plain = [p for p in metadata_dir.glob("v*.metadata.json") if not re.search(r"\.[a-z0-9]+\.metadata\.json$", p.name)]
assert plain, metadata_dir
latest = max(plain, key=lambda p: int(re.match(r"v(\d+)", p.name).group(1)))
metadata = json.loads(latest.read_text())
metadata["last-updated-ms"] += 1
version = int(re.match(r"v(\d+)", latest.name).group(1))
(metadata_dir / f"v{version + 1}.gz.metadata.json").write_bytes(gzip.compress(json.dumps(metadata).encode()))
PUBLISH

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

for ((attempt = 0; attempt < 30; ++attempt)); do
    if test -f "${TABLE_PATH}metadata/v5.gz.metadata.json" && test -z "$(find "${TABLE_PATH}data" -name '*-deletes.parquet')"; then
        break
    fi
    sleep 1
done

test -f "${TABLE_PATH}metadata/v5.gz.metadata.json"; echo $?
find "${TABLE_PATH}data" -name '*-deletes.parquet' | wc -l
${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE} SYNC"
rm -rf "${TABLE_PATH}" 2>/dev/null