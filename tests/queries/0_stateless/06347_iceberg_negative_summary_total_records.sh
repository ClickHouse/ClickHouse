#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# https://github.com/ClickHouse/ClickHouse/issues/143658
# A negative `total-records` in the snapshot summary must not be returned as the trivial count().

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

TABLE="t_06347_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_06347_${RANDOM}/"
trap 'rm -rf "${TABLE_PATH}" 2>/dev/null' EXIT

counts() {
    for trivial in 1 0; do
        ${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --optimize_trivial_count_query=${trivial} \
            --query "SELECT count() FROM ${TABLE}"
    done
}

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}')"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --query "INSERT INTO ${TABLE} VALUES (1), (2), (3)"

python3 - "${TABLE_PATH}metadata" <<'PY'
import glob, json, sys
for path in glob.glob(sys.argv[1] + "/*.metadata.json"):
    meta = json.load(open(path))
    for snapshot in meta.get("snapshots", []):
        snapshot["summary"]["total-records"] = "-5"
    json.dump(meta, open(path, "w"))
PY

# An attached table keeps the metadata version it already parsed, so reload it to pick up the edit.
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --query "DETACH TABLE ${TABLE}"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --send_logs_level=fatal --query "ATTACH TABLE ${TABLE}"
counts

# The next commit carries the negative total forward as -4.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --query "INSERT INTO ${TABLE} VALUES (4)"
counts

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE} SYNC"
