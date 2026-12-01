#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# An INSERT merges the small manifests of the parent snapshot. A manifest that cannot be rewritten is carried forward as
# it is, and the others are merged: otherwise it would keep every small manifest of the table from being merged, and
# each INSERT would read all of them again.
# Here the manifest of the first insert cannot be rewritten: `truncate[10]` of `-2147483648` is `-2147483650`, which
# does not fit the Iceberg `int` of the partition type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

T="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${T}"

trap 'rm -rf "${TABLE_PATH}"' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --iceberg_manifest_min_count_to_compact=3"

# Manifests of the current snapshot, and the added and existing data files they list.
manifests()
{
    local manifest_list
    manifest_list=$(python3 - "${TABLE_PATH}/metadata" <<'PY'
import glob, json, os, re, sys
directory = sys.argv[1]
latest = max(glob.glob(os.path.join(directory, "*.metadata.json")), key=lambda p: int(re.search(r"v(\d+)[^/]*\.metadata\.json$", p).group(1)))
meta = json.load(open(latest))
snapshot = next(s for s in meta["snapshots"] if s["snapshot-id"] == meta["current-snapshot-id"])
path = snapshot["manifest-list"]
if path.startswith("file://"):
    path = path[len("file://"):]
print(path)
PY
)
    ${CLIENT} --query "SELECT count(), sum(added_files_count), sum(existing_files_count) FROM file('${manifest_list}', 'Avro')"
}

${CLIENT} --query "CREATE TABLE ${T} (p Int32, v Int32) ENGINE = IcebergLocal('${TABLE_PATH}/', 'Parquet') PARTITION BY icebergTruncate(10, p)"

${CLIENT} -m --query "
    INSERT INTO ${T} VALUES (-2147483648, 1);
    INSERT INTO ${T} VALUES (0, 2);
    INSERT INTO ${T} VALUES (0, 3);"
# Below the threshold: three manifests.
manifests

# The manifests of the second and the third insert are merged, the manifest of the first one is kept.
${CLIENT} --query "INSERT INTO ${T} VALUES (0, 4)"
manifests

# The merged manifest is merged again with the manifest of the fourth insert.
${CLIENT} --query "INSERT INTO ${T} VALUES (10, 5)"
manifests

${CLIENT} --query "SELECT p, v FROM ${T} ORDER BY v"
${CLIENT} --query "SELECT v FROM ${T} WHERE p = -2147483648"
${CLIENT} --query "SELECT v FROM ${T} WHERE p = 0 ORDER BY v"

${CLIENT} --query "DROP TABLE ${T}"
