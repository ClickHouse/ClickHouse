#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: Iceberg needs Avro and Delta Lake needs delta-kernel-rs, neither is in the fast test build
# Tag no-msan: delta-kernel-rs is not built with MSan

# `summary` is optional for a snapshot of a v1 table (Iceberg spec, https://iceberg.apache.org/spec/#snapshots).
# docs/reference/system-tables/iceberg_history.mdx describes the `operation` column of the listing with
# "The UNKNOWN status means either that we were unable to read the summary or that it is empty (it's
# optional for v1)", so a snapshot without a summary is still a row, with operation UNKNOWN and an empty
# summary map. The same page says the table holds "the snapshot history of Iceberg tables existing in
# ClickHouse", so a table of another data lake format in the same database contributes no row, and walking
# it raises no error even while the listing is told to insist on metadata access.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg.lib
. "$CUR_DIR"/iceberg.lib

ROOT="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${ROOT:?}"
trap 'rm -rf "${ROOT:?}"' EXIT

# Two append snapshots: the second one is the current snapshot and the child of the first.
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE ice (x Int32) ENGINE = IcebergLocal('${ROOT}/ice/', 'Parquet') SETTINGS iceberg_format_version = 1;
    INSERT INTO ice VALUES (1);
    INSERT INTO ice VALUES (2);"

# Drop the summary of the second snapshot, the current one. The edit is committed as a new metadata
# version, so that the listing cannot answer from a version it has already read.
iceberg_edit_metadata "${ROOT}/ice/metadata" 'del(.snapshots[1].summary)' > /dev/null

${CLICKHOUSE_CLIENT} --query "
    SET allow_experimental_delta_kernel_rs = 1, allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
    CREATE TABLE delta (x Int32) ENGINE = DeltaLakeLocal('${ROOT}/delta/', Parquet);"

# The settings the listing itself reads: the share lock it takes on every table it walks, whether a table
# whose metadata cannot be read aborts the listing, and the metadata files cache, which the listing turns
# off for itself, so the value given here must make no difference.
settings="SETTINGS lock_acquire_timeout = 120, database_datalake_require_metadata_access = 1, use_iceberg_metadata_files_cache = 0"

# Both snapshots are ancestors of the current one; the edited one is the current snapshot itself.
# `operation` is the order: the snapshot ids are random and both commits can share one millisecond.
echo '--- table, operation, summary is not empty, is an ancestor of the current snapshot ---'
${CLICKHOUSE_CLIENT} --query "
    SELECT table, operation, length(summary) > 0, is_current_ancestor
    FROM system.iceberg_history WHERE database = currentDatabase() ORDER BY operation ${settings}"

echo '--- rows of the Delta Lake table in the same database ---'
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM system.iceberg_history
    WHERE database = currentDatabase() AND table = 'delta' ${settings}"

echo '--- the Iceberg table still reads both of its rows ---'
${CLICKHOUSE_CLIENT} --query "
    SELECT x FROM ice ORDER BY x;
    DROP TABLE ice SYNC;
    DROP TABLE delta SYNC;"
