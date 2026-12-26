#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# The rewrite of data manifests (the merge on INSERT and OPTIMIZE TABLE ... MANIFEST) with a `truncate` partition of a
# decimal column. The partition type is the type of the source column:
# - a decimal wider than 18 digits is rewritten like the narrower ones;
# - `truncate` rounds towards negative infinity, so the truncated value can have more digits than the type:
#   `truncate[9000000]` of `-0.01` of a `decimal(5, 2)` is `-90000.00`. Its Avro `fixed` would keep only the low bytes
#   of the value, and the files would be pruned by a filter. Such a manifest is not rewritten.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PREFIX="t_${CLICKHOUSE_DATABASE}_${RANDOM}"

trap 'rm -rf "${USER_FILES_PATH}/${PREFIX}_"*' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0"

# Manifests of the current snapshot, and the added and existing data files they list.
manifests()
{
    local manifest_list
    manifest_list=$(python3 - "${USER_FILES_PATH}/$1/metadata" <<'PY'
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

OPTIMIZE_SETTINGS="allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1, iceberg_insert_single_manifest_for_all_partitions = 1"

echo "wide decimal"
T="${PREFIX}_wide"
${CLIENT} --query "
    CREATE TABLE ${T} (d Decimal(20, 2), v Int32)
    ENGINE = IcebergLocal('${USER_FILES_PATH}/${T}/', 'Parquet') PARTITION BY icebergTruncate(10, d)"
# The third insert merges the manifests of the first two.
${CLIENT} --iceberg_manifest_min_count_to_compact=2 -m --query "
    INSERT INTO ${T} VALUES (1.25, 1);
    INSERT INTO ${T} VALUES (-25.03, 2);
    INSERT INTO ${T} VALUES (123456789012345678.91, 3);"
manifests "${T}"
${CLIENT} --query "OPTIMIZE TABLE ${T} MANIFEST SETTINGS ${OPTIMIZE_SETTINGS}"
manifests "${T}"
${CLIENT} --query "SELECT d, v FROM ${T} ORDER BY v"
${CLIENT} --query "SELECT v FROM ${T} WHERE d < 0"
${CLIENT} --query "SELECT v FROM ${T} WHERE d = toDecimal128('123456789012345678.91', 2)"
${CLIENT} --query "DROP TABLE ${T}"

echo "truncated value with more digits than the type"
T="${PREFIX}_overflow"
${CLIENT} --query "
    CREATE TABLE ${T} (d Decimal(5, 2), v Int32)
    ENGINE = IcebergLocal('${USER_FILES_PATH}/${T}/', 'Parquet') PARTITION BY icebergTruncate(9000000, d)"
${CLIENT} --iceberg_manifest_min_count_to_compact=2 -m --query "
    INSERT INTO ${T} VALUES (-0.01, 1);
    INSERT INTO ${T} VALUES (-0.01, 2);
    INSERT INTO ${T} VALUES (-0.01, 3);"
# Nothing is merged, and the filter finds all the rows.
manifests "${T}"
${CLIENT} --query "SELECT v FROM ${T} WHERE d = -0.01 ORDER BY v"
${CLIENT} --query "OPTIMIZE TABLE ${T} MANIFEST SETTINGS ${OPTIMIZE_SETTINGS}" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
manifests "${T}"
${CLIENT} --query "SELECT v FROM ${T} WHERE d = -0.01 ORDER BY v"
${CLIENT} --query "DROP TABLE ${T}"
