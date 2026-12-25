#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table whose loading fails at startup can still be dropped or detached. Every clickhouse-local run below is a restart.

data_dir="${CLICKHOUSE_TMP}/data_${CLICKHOUSE_DATABASE}"
rm -rf "$data_dir"

local_run()
{
    ${CLICKHOUSE_LOCAL} --path "$data_dir" "$@"
}

uuid=$(local_run --query "
    CREATE DATABASE d;
    CREATE TABLE d.broken (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS object_shared_data_serialization_version = 'advanced';
    INSERT INTO d.broken VALUES (1);
    CREATE TABLE d.detach_broken (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS object_shared_data_serialization_version = 'advanced';
    INSERT INTO d.detach_broken VALUES (2);
    CREATE TABLE d.set_broken (x UInt64) ENGINE = Set SETTINGS persistent = 0;
    CREATE TABLE memory_broken (x UInt8) ENGINE = Memory SETTINGS max_rows_to_keep = 100;
    CREATE TABLE d.inc_source (k UInt64) ENGINE = MergeTree ORDER BY k
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, object_shared_data_serialization_version = 'advanced';
    CREATE TABLE d.inc_target (k UInt64) ENGINE = MergeTree ORDER BY k;
    CREATE MATERIALIZED VIEW d.inc_view REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO d.inc_target EMPTY AS SELECT k FROM d.inc_source;
    SELECT uuid FROM system.tables WHERE database = 'd' AND name = 'broken';
")

# A setting value that this version does not know makes the table fail to load.
sed -i "s/'advanced'/'from_a_newer_version'/" "$(find "$data_dir/store" -name 'broken.sql')"
sed -i "s/max_rows_to_keep = 100/max_rows_to_keep = 'from_a_newer_version'/" "$(find "$data_dir/store" -name 'memory_broken.sql')"
sed -i "s/persistent = 0/persistent = 'from_a_newer_version'/" "$(find "$data_dir/store" -name 'set_broken.sql')"
sed -i "s/'advanced'/'from_a_newer_version'/" "$(find "$data_dir/store" -name 'inc_source.sql')"
sed -i "s/'advanced'/'from_a_newer_version'/" "$(find "$data_dir/store" -name 'detach_broken.sql')"

local_run --query "
    SELECT * FROM d.broken; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    SELECT * FROM memory_broken; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    DROP VIEW d.broken; -- { serverError INCORRECT_QUERY }
    SET max_table_size_to_drop = 1;
    DROP TABLE d.broken; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
    SET max_table_size_to_drop = 0;
    -- The source of an incremental refreshable view can be dropped only after the view.
    DROP TABLE d.inc_source SYNC; -- { serverError HAVE_DEPENDENT_OBJECTS }
    DROP TABLE d.inc_view SYNC;
    DROP TABLE d.inc_source SYNC;
    -- Set does not support dropping without loading.
    DROP TABLE d.set_broken SYNC; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    -- A table that failed to load can be detached, whatever its engine, and ATTACH loads it again.
    DETACH TABLE d.set_broken;
    DETACH TABLE memory_broken;
    DETACH TABLE d.detach_broken PERMANENTLY;
    SELECT table, is_permanently FROM system.detached_tables WHERE database = 'd' ORDER BY table;
    ATTACH TABLE d.detach_broken; -- { serverError BAD_ARGUMENTS }
"
sed -i "s/persistent = 'from_a_newer_version'/persistent = 0/" "$(find "$data_dir/store" -name 'set_broken.sql')"
sed -i "s/'from_a_newer_version'/'advanced'/" "$(find "$data_dir/store" -name 'detach_broken.sql')"

# The user may drop d.broken only.
users_xml="$(realpath "${CLICKHOUSE_TMP}")/users_${CLICKHOUSE_DATABASE}.xml"
cat > "$users_xml" <<'EOF'
<clickhouse>
    <profiles><default></default></profiles>
    <quotas><default></default></quotas>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <grants><query>GRANT DROP TABLE ON d.broken</query></grants>
        </default>
    </users>
</clickhouse>
EOF
local_run --query "
    DETACH TABLE memory_broken; -- { serverError ACCESS_DENIED }
    DROP TABLE memory_broken SYNC; -- { serverError ACCESS_DENIED }
    SET max_table_size_to_drop = 0;
    DROP TABLE d.broken SYNC;
" -- --users_config="$users_xml"

test -d "$data_dir/store/${uuid:0:3}/$uuid" || echo 'data removed'

local_run --query "
    DROP TABLE memory_broken SYNC;
    CREATE TABLE d.broken (s String) ENGINE = Memory;
    CREATE TABLE memory_broken (x UInt8) ENGINE = Memory;
    DROP TABLE d.set_broken SYNC;
    ATTACH TABLE d.detach_broken;
    SELECT x FROM d.detach_broken;
    SELECT database, name FROM system.tables WHERE name IN ('broken', 'memory_broken') ORDER BY name;
"
ls "$data_dir/metadata_dropped" | wc -l

rm -rf "$data_dir" "$users_xml"

# A table on an inline disk keeps the error: in a `lazy_load_tables` database its disk is unknown until the table loads.
inline_dir="$(realpath "${CLICKHOUSE_TMP}")/inline_${CLICKHOUSE_DATABASE}"
rm -rf "$inline_dir"
mkdir -p "$inline_dir/disks"
inline_run()
{
    ${CLICKHOUSE_LOCAL} --path "$inline_dir/data" --query "$1" -- --custom_local_disks_base_directory="$inline_dir/disks/"
}
inline_run "
    CREATE DATABASE d SETTINGS lazy_load_tables = 1;
    CREATE TABLE d.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local, path = '$inline_dir/disks/t/');
    INSERT INTO d.t VALUES (1);
    CREATE TABLE d.t2 (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local, path = '$inline_dir/disks/t2/');
    INSERT INTO d.t2 VALUES (1);
"
# Older definitions could repeat `disk`. The last value still selects the inline disk.
metadata="$(find "$inline_dir/data/store" -name 't2.sql')"
sed -i "s/SETTINGS disk =/SETTINGS disk = 'default', disk =/" "$metadata"
grep -qF "disk = 'default', disk =" "$metadata" || exit 1
sed -i 's/`x` UInt64/`x` UInt640/' "$(find "$inline_dir/data/store" -name 't.sql')" "$metadata"
inline_run "
    SET max_table_size_to_drop = 0;
    DROP TABLE d.t SYNC; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    DROP TABLE d.t2 SYNC; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    DETACH TABLE d.t;
"
rm -rf "$inline_dir"
