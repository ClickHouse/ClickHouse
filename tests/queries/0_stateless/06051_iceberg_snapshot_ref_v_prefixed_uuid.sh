#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --use_iceberg_metadata_files_cache=0 --iceberg_list_only_v_prefixed_metadata_files=1"
TABLE="t_iceberg_ref_v_prefix_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"

python3 - "${TABLE_PATH}metadata" <<'PY'
import os, re, sys
d = sys.argv[1]
versions = [(int(m.group(1)), f) for f in os.listdir(d) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f))]
version, filename = max(versions)
os.rename(os.path.join(d, filename), os.path.join(d, f"v{version}-11111111-2222-3333-4444-555555555555.metadata.json"))
PY

$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'release')" > /dev/null

echo "ref_count"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'release'"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
