#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The cloud build runs `OPTIMIZE` through a different code path.
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")
if [[ "${IS_CLOUD}" == "1" ]]; then
    cat "${CUR_DIR}/$(basename "${BASH_SOURCE[0]}" .sh).reference"
    exit 0
fi

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_insert_merge_manifests=1 --iceberg_insert_manifest_min_count_to_merge=2"

TABLE="t_${CLICKHOUSE_DATABASE}_optimize_after_drop_partition"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}" >/dev/null 2>&1
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (p Int64, v Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY p"

${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES (1, 1)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES (1, 2)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES (2, 3), (2, 4)"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${TABLE} DELETE WHERE v = 4"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${TABLE} DROP PARTITION 1"

# The removal metrics of a snapshot summary are optional, so publish the same metadata with only `operation` in the summary
# of the snapshot of `DROP PARTITION`.
python3 - "${TABLE_PATH}metadata" <<'PY'
import json, os, re, sys
metadata_dir = sys.argv[1]
version = max(int(m.group(1)) for f in os.listdir(metadata_dir) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
with open(os.path.join(metadata_dir, f"v{version}.metadata.json")) as f:
    metadata = json.load(f)
for snapshot in metadata["snapshots"]:
    if snapshot["snapshot-id"] == metadata["current-snapshot-id"]:
        assert snapshot["summary"]["operation"] == "delete"
        snapshot["summary"] = {"operation": "delete"}
with open(os.path.join(metadata_dir, f"v{version + 1}.metadata.json"), "w") as f:
    json.dump(metadata, f)
hint = os.path.join(metadata_dir, "version-hint.text")
if os.path.exists(hint):
    with open(hint, "w") as f:
        f.write(str(version + 1))
PY

echo "--- before OPTIMIZE"
${CLICKHOUSE_CLIENT} --query "SELECT p, v FROM ${TABLE} ORDER BY p, v"

${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${TABLE} SETTINGS allow_experimental_iceberg_compaction = 1"

echo "--- after OPTIMIZE"
${CLICKHOUSE_CLIENT} --query "SELECT p, v FROM ${TABLE} ORDER BY p, v"
${CLICKHOUSE_CLIENT} --query "
    SELECT 'position delete files', countIf(content = 'POSITION_DELETE')
    FROM system.iceberg_files WHERE database = currentDatabase() AND table = '${TABLE}'"
