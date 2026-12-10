#!/usr/bin/env bash
# Tags: no-shared-merge-tree, no-object-storage, no-s3-storage
# A stored UNIQUE KEY + TTL table loads; MATERIALIZE TTL, UPDATE, OPTIMIZE FINAL and OPTIMIZE DRY RUN PARTS refuse it with SUPPORT_IS_DISABLED; REMOVE TTL lifts the refusal.
# Red if a guard is dropped, or if REMOVE TTL leaves it: the last DRY RUN PARTS then throws SUPPORT_IS_DISABLED, not NO_SUCH_DATA_PART.
# no-shared-merge-tree, no-object-storage, no-s3-storage: UNIQUE KEY needs a plain MergeTree on a disk with transactions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# clickhouse-local, with the stored definition rewritten to carry TTL, which a new one cannot have; the table stays empty, as a UNIQUE KEY INSERT needs Keeper.

$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/05625_data" --enable_unique_key 1 -q "CREATE TABLE uk_ttl_attach (id UInt64, d Date, v String) ENGINE = MergeTree UNIQUE KEY (id) ORDER BY (id)"
$CLICKHOUSE_LOCAL --param_metadata="${CLICKHOUSE_TMP:?}/05625_data/metadata/default/uk_ttl_attach.sql" --param_copy="${CLICKHOUSE_TMP:?}/05625_data.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, '\nUNIQUE KEY (id)\n', '\nUNIQUE KEY (id) TTL d + toIntervalDay(1)\n') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/05625_data" -q "
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'uk_ttl_attach' AND create_table_query LIKE '%TTL%';
    ALTER TABLE uk_ttl_attach MATERIALIZE TTL; -- { serverError SUPPORT_IS_DISABLED }
    ALTER TABLE uk_ttl_attach UPDATE d = toDate('2000-01-01') WHERE id = 1; -- { serverError SUPPORT_IS_DISABLED }
    OPTIMIZE TABLE uk_ttl_attach FINAL; -- { serverError SUPPORT_IS_DISABLED }
    OPTIMIZE TABLE uk_ttl_attach DRY RUN PARTS 'all_1_1_0', 'all_2_2_0'; -- { serverError SUPPORT_IS_DISABLED }
    ALTER TABLE uk_ttl_attach REMOVE TTL;
    ALTER TABLE uk_ttl_attach UPDATE d = toDate('2000-01-01') WHERE id = 1 SETTINGS mutations_sync = 2;
    OPTIMIZE TABLE uk_ttl_attach DRY RUN PARTS 'all_1_1_0', 'all_2_2_0'; -- { serverError NO_SUCH_DATA_PART }"
rm -rf "${CLICKHOUSE_TMP:?}/05625_data" "${CLICKHOUSE_TMP:?}/05625_data.sql"
