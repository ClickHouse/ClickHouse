#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# An INSERT merges the small manifests of the parent snapshot. A manifest that cannot be rewritten is carried forward as
# it is, and the others are merged: otherwise it would keep every small manifest of the table from being merged, and
# each INSERT would read all of them again.
# Here the two data manifests of the fixture `iceberg_truncate_int_legacy_long` (see 05615) cannot be rewritten:
# ClickHouse 26.10 recorded `truncate[10]` of `-2147483648` of an `int` column as the `long` `-2147483650`, which does
# not fit the Iceberg `int` of the partition type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

T="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${T}"

trap 'rm -rf "${TABLE_PATH}"' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --iceberg_manifest_min_count_to_compact=3"

# Data manifests of the current snapshot, and the added and existing data files they list.
manifests()
{
    local manifest_list
    # The metadata keeps the location the fixture was written at, so only the file name of the manifest list is used.
    manifest_list=$(python3 - "${TABLE_PATH}/metadata" <<'PY'
import glob, json, os, re, sys
directory = sys.argv[1]
latest = max(glob.glob(os.path.join(directory, "*.metadata.json")), key=lambda p: int(re.search(r"v(\d+)[^/]*\.metadata\.json$", p).group(1)))
meta = json.load(open(latest))
snapshot = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
print(os.path.join(directory, os.path.basename(snapshot["manifest-list"])))
PY
)
    ${CLIENT} --query "
        SELECT count(), sum(added_files_count), sum(existing_files_count) FROM file('${manifest_list}', 'Avro') WHERE content = 0"
}

cp -r "${CUR_DIR}/data_minio/iceberg_truncate_int_legacy_long" "${TABLE_PATH}"
${CLIENT} --query "CREATE TABLE ${T} ENGINE = IcebergLocal('${TABLE_PATH}/', 'Parquet')"
# The two data manifests of the fixture.
manifests

${CLIENT} --query "INSERT INTO ${T} VALUES (4, 0)"
# Below the threshold: three manifests.
manifests

# The manifests of the fixture are kept, and the manifest of the first insert has no other manifest to be merged with.
${CLIENT} --query "INSERT INTO ${T} VALUES (5, 0)"
manifests

# The manifests of the first and the second insert are merged, the manifests of the fixture are kept.
${CLIENT} --query "INSERT INTO ${T} VALUES (6, 0)"
manifests

# The merged manifest is merged again with the manifest of the third insert.
${CLIENT} --query "INSERT INTO ${T} VALUES (7, 10)"
manifests

${CLIENT} --query "SELECT id, x FROM ${T} ORDER BY id"
${CLIENT} --query "SELECT id FROM ${T} WHERE x = -2147483648 ORDER BY id"
${CLIENT} --query "SELECT id FROM ${T} WHERE x = 0 ORDER BY id"

${CLIENT} --query "DROP TABLE ${T}"
