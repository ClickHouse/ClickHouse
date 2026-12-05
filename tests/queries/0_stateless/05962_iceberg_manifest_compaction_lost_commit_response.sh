#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel
# - no-fasttest: needs Iceberg writes.
# - no-parallel: the fail point is global, and the compaction of another test could hit it.

# `OPTIMIZE TABLE ... MANIFEST` whose metadata file was written, but whose response was lost, is published. The
# compaction must recognize its own snapshot and succeed, instead of removing the manifests and the manifest list
# that the published snapshot references.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT iceberg_compaction_lose_metadata_commit_response" ||:; rm -rf "${TABLE_PATH}"' EXIT

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet');
    INSERT INTO ${TABLE} VALUES (1);
    INSERT INTO ${TABLE} VALUES (2);
    INSERT INTO ${TABLE} VALUES (3);"

${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT iceberg_compaction_lose_metadata_commit_response"
${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --iceberg_manifest_min_count_to_compact=1 --query "OPTIMIZE TABLE ${TABLE} MANIFEST"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(id) FROM ${TABLE}"
${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(id) FROM icebergLocal('${TABLE_PATH}', 'Parquet')"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE} SYNC"
