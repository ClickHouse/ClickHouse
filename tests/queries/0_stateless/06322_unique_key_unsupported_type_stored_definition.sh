#!/usr/bin/env bash
# Tags: no-shared-merge-tree, no-object-storage, no-s3-storage
# A stored UNIQUE KEY definition on a type that CREATE TABLE refuses (IPv4) still loads and can be dropped; a CREATE ... AS of it is refused.
# Red if the type check runs on a stored definition: the table then fails to load.
# no-shared-merge-tree, no-object-storage, no-s3-storage: UNIQUE KEY needs a plain MergeTree on a disk with transactions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/06322_data" --enable_unique_key 1 -q "CREATE TABLE uk_stored_ipv4 (id UInt64, u UInt32) ENGINE = MergeTree UNIQUE KEY (u) ORDER BY id"
$CLICKHOUSE_LOCAL --param_metadata="${CLICKHOUSE_TMP:?}/06322_data/metadata/default/uk_stored_ipv4.sql" --param_copy="${CLICKHOUSE_TMP:?}/06322_data.sql" -q "
    SET engine_file_truncate_on_insert = 1;
    INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
        SELECT replaceOne(raw_blob, '\`u\` UInt32', '\`u\` IPv4') FROM file({metadata:String}, 'RawBLOB');
    INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
$CLICKHOUSE_LOCAL --path="${CLICKHOUSE_TMP:?}/06322_data" --enable_unique_key 1 -q "
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'uk_stored_ipv4' AND create_table_query LIKE '%IPv4%';
    CREATE TABLE uk_copy AS uk_stored_ipv4; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
    DROP TABLE uk_stored_ipv4;
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'uk_stored_ipv4';"
rm -rf "${CLICKHOUSE_TMP:?}/06322_data" "${CLICKHOUSE_TMP:?}/06322_data.sql"
