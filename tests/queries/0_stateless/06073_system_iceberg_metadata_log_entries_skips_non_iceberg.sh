#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: Iceberg needs Avro and Delta Lake needs delta-kernel-rs, neither is in the fast test build
# Tag no-msan: delta-kernel-rs is not built with MSan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# docs/reference/system-tables/iceberg_metadata_log_entries.mdx: the table "contains the metadata
# files of Iceberg tables existing in ClickHouse, with one row per metadata file. It will be empty
# if you don't have any Iceberg tables in ClickHouse."
# Two consequences of that wording are checked here:
#  * a database that also holds tables which are not Iceberg tables contributes rows for the Iceberg
#    table only, and walking the others raises no error. Both kinds of "not an Iceberg table" are
#    present: a MergeTree table, which is no object storage table at all, and a Delta Lake table,
#    which is an object storage table of another data lake format.
#  * a user who is not allowed to see the Iceberg table gets no rows for it. The user of this test
#    holds no grant on the Iceberg table at all, so the empty result is correct under both the
#    global access check of the listing and the per-table one. The test deliberately does not cover
#    a user with a table-scoped grant: for such a user the listing is empty as well, which is a
#    product defect tracked in https://github.com/ClickHouse/ClickHouse/issues/139016 (the same for
#    system.iceberg_history), so that result is not asserted here.

ICEBERG_PATH="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_ice"
DELTA_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}_delta"
user="u_${CLICKHOUSE_DATABASE}"

rm -rf "${ICEBERG_PATH}" "${DELTA_PATH}"

${CLICKHOUSE_CLIENT} --query "
    SET allow_experimental_insert_into_iceberg = 1;
    CREATE TABLE ice (id Int32) ENGINE = IcebergLocal('${ICEBERG_PATH}', 'Parquet');
    INSERT INTO ice VALUES (1);
    CREATE TABLE plain (id Int32) ENGINE = MergeTree ORDER BY id;
"

${CLICKHOUSE_CLIENT} --query "
    SET allow_experimental_delta_kernel_rs = 1, allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
    CREATE TABLE delta (id Int32) ENGINE = DeltaLakeLocal('${DELTA_PATH}', Parquet);
"

# The settings the listing itself reads: the share lock timeout it takes on every table it walks,
# whether a table whose metadata cannot be read aborts the listing, and the metadata files cache,
# which the listing turns off for itself, so the value given here must make no difference.
settings="SETTINGS lock_acquire_timeout = 120, database_datalake_require_metadata_access = 0, use_iceberg_metadata_files_cache = 0"

echo '--- tables in the database ---'
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE database = currentDatabase()"

echo '--- of the three tables only the Iceberg one is listed ---'
${CLICKHOUSE_CLIENT} --query "
    SELECT count() > 0, countDistinct(table), min(table)
    FROM system.iceberg_metadata_log_entries
    WHERE database = currentDatabase() ${settings};

    SELECT count()
    FROM system.iceberg_metadata_log_entries
    WHERE database = currentDatabase() AND table IN ('plain', 'delta') ${settings};
"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT ON system.iceberg_metadata_log_entries TO ${user};
"

echo '--- a user who may not see the Iceberg table gets no rows for it ---'
${CLICKHOUSE_CLIENT} --user "${user}" --query "
    SELECT count()
    FROM system.iceberg_metadata_log_entries
    WHERE database = '${CLICKHOUSE_DATABASE}' ${settings};
"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"

rm -rf "${ICEBERG_PATH}" "${DELTA_PATH}"
