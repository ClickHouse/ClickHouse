#!/usr/bin/env bash
# Tags: no-fasttest
# Regression test for https://github.com/ClickHouse/ClickHouse/issues/143443
# The optional `snapshot-log` and `metadata-log` of the Iceberg metadata can be JSON `null`, which is read as an empty log.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}_null_log"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (v Int32) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES (1)"

python3 - "${TABLE_PATH}" <<'PY'
import json
import sys
from pathlib import Path

path = max((Path(sys.argv[1]) / "metadata").glob("v*.metadata.json"), key=lambda p: int(p.name.split(".")[0][1:]))
metadata = json.loads(path.read_text())
metadata["snapshot-log"] = None
metadata["metadata-log"] = None
path.write_text(json.dumps(metadata))
PY

${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --query "
    SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}'
"

# An insert writes the logs again.
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES (2)"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --query "
    SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}';
    SELECT sum(v) FROM ${TABLE};
"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
