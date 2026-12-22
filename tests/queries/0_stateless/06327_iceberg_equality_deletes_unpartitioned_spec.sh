#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-replicated-database: IcebergLocal is non-replicated.

# "Equality delete files stored with an unpartitioned spec are applied as global deletes": they apply to the data files of
# every partition spec. An equality delete of a partitioned spec stays in its partition, also when the source column of
# the partition field is missing from the schema of its manifest.
# The fixtures are described in data_minio/deletes_db/README.md (`eq_deletes_global_table`, `eq_deletes_global_void_table`,
# `eq_deletes_dropped_source_table`).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
for table in eq_deletes_global_table eq_deletes_global_void_table eq_deletes_dropped_source_table; do
    cp -r "${CUR_DIR}/data_minio/deletes_db/${table}" "${CLICKHOUSE_USER_FILES_UNIQUE}/${table}"
done

${CLICKHOUSE_CLIENT} --query "SELECT id, p, name FROM icebergLocal('${CLICKHOUSE_USER_FILES_UNIQUE}/eq_deletes_global_table/') ORDER BY name"
${CLICKHOUSE_CLIENT} --query "SELECT name FROM icebergLocal('${CLICKHOUSE_USER_FILES_UNIQUE}/eq_deletes_global_table/') WHERE p = 2 ORDER BY name"
${CLICKHOUSE_CLIENT} --query "SELECT id, p, name FROM icebergLocal('${CLICKHOUSE_USER_FILES_UNIQUE}/eq_deletes_global_void_table/') ORDER BY name"
${CLICKHOUSE_CLIENT} --query "SELECT id, name FROM icebergLocal('${CLICKHOUSE_USER_FILES_UNIQUE}/eq_deletes_dropped_source_table/') ORDER BY name"

rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
