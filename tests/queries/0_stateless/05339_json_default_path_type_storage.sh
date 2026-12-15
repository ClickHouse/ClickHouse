#!/usr/bin/env bash
set -euo pipefail

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Emits SQL for one `<type> <shared data version> <part layout> [alter]` storage + merge check.
# Combining all storage cases into one client invocation avoids spawning dozens of clients under
# sanitizers and remote-storage / ParallelReplicas flaky checks.
function storage_sql()
{
    local type=$1 version=$2 layout=$3 do_alter=${4:-0}
    local bytes=1000000000 substreams=1
    if [ "$layout" = wide ]; then bytes=0; fi
    if [ "$layout" = compact_without_substreams ]; then substreams=0; fi
    local is_nullable=0
    if [[ "$type" == *Nullable* ]]; then is_nullable=1; fi
    # Different insertion orders select different runtime paths. All paths in rows 1 and 2 are
    # explicit non-default values, so moving them between runtime/shared storage must preserve comparison and hashes.
    cat <<EOF
DROP TABLE IF EXISTS dpt_storage;
DROP TABLE IF EXISTS dpt_missing;
CREATE TABLE dpt_storage (id UInt64, j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE $type))
ENGINE=MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part=$bytes, min_rows_for_wide_part=0,
    index_granularity=1, write_marks_for_substreams_in_compact_parts=$substreams, object_serialization_version='v3',
    object_shared_data_serialization_version='$version',
    object_shared_data_serialization_version_for_zero_level_parts='$version',
    object_shared_data_buckets_for_compact_part=2, object_shared_data_buckets_for_wide_part=2;
SYSTEM STOP MERGES dpt_storage;
INSERT INTO dpt_storage VALUES (1, '{"a":1,"b":2,"n":{"c":3}}');
INSERT INTO dpt_storage VALUES (2, '{"b":2,"n":{"c":3},"a":1}');
SELECT throwIf(uniqExact(sipHash64(j)) != 1, 'hash depends on runtime path selection') FROM dpt_storage;
SELECT throwIf(uniqExact(j) != 1, 'distinct depends on runtime path selection') FROM dpt_storage;
SELECT throwIf(count() != 1, 'grouping depends on runtime path selection') FROM (SELECT j FROM dpt_storage GROUP BY j)
    SETTINGS allow_suspicious_types_in_group_by=1;
SELECT throwIf(countIf(toString(j.a) != '1' OR toString(j.b) != '2' OR toString(j.n.c) != '3') != 0) FROM dpt_storage;
SELECT throwIf(countIf(toString(j.^n) != '{"c":3}' AND toString(j.^n) != '{"c":"3"}') != 0) FROM dpt_storage;
-- Reading both a dynamic path subcolumn and the whole JSON column in the same query must not rewind shared prefix streams.
SELECT throwIf(countIf(toString(j.a) != '1' OR sipHash64(j) = 0) != 0) FROM dpt_storage;
-- Missing vs explicit default: for Nullable DPT, path a is missing in id=3 and explicit 0 in id=4;
-- for non-Nullable DPT (Int64), 0 is default(Int64) so treated as absent; for String, '0' is non-default.
INSERT INTO dpt_storage VALUES (3, '{"b":1}'), (4, '{"a":0,"b":1}');
CREATE TABLE dpt_missing ENGINE=Memory AS SELECT id, j, sipHash64(j) AS h FROM dpt_storage WHERE id IN (3, 4);
SELECT throwIf(countIf(has(JSONAllPaths(j), 'a') != (id = 4 AND ($is_nullable = 1 OR '$type' = 'String'))) != 0, 'missing/default path mismatch') FROM dpt_storage WHERE id IN (3, 4);
SELECT throwIf(countIf(s.j != e.j OR sipHash64(s.j) != e.h) != 0, 'missing path changed hash')
    FROM dpt_storage AS s JOIN dpt_missing AS e ON s.id = e.id;
SYSTEM START MERGES dpt_storage;
OPTIMIZE TABLE dpt_storage FINAL;
SELECT throwIf(countIf(has(JSONAllPaths(j), 'a') != (id = 4 AND ($is_nullable = 1 OR '$type' = 'String'))) != 0, 'merge changed missing/default path') FROM dpt_storage WHERE id IN (3, 4);
SELECT throwIf(countIf(s.j != e.j OR sipHash64(s.j) != e.h) != 0, 'merge changed missing vs default')
    FROM dpt_storage AS s JOIN dpt_missing AS e ON s.id = e.id;
SELECT throwIf(countIf(s.j.a != e.j.a) != 0, 'extraction of missing path changed')
    FROM dpt_storage AS s JOIN dpt_missing AS e ON s.id = e.id;
SELECT throwIf(countIf(toString(j.a) != '1' OR sipHash64(j) = 0) != 0) FROM dpt_storage WHERE id < 3;
EOF
    if [ "$do_alter" = 1 ]; then
        cat <<EOF
ALTER TABLE dpt_storage MODIFY COLUMN j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE String) SETTINGS mutations_sync=2;
SELECT throwIf(countIf(j.a != '1' OR j.b != '2' OR j.n.c != '3') != 0, 'ALTER changed values') FROM dpt_storage WHERE id < 3;
EOF
    fi
    cat <<EOF
DROP TABLE dpt_storage;
DROP TABLE dpt_missing;
EOF
}

# Every shared data version and every part layout, without the full cross product, in one client session.
{
    storage_sql Int64 map compact_without_substreams 1
    storage_sql Int64 map_with_buckets wide 0
    storage_sql Int64 advanced compact 0
    storage_sql Int64 advanced wide 1
    storage_sql String advanced wide 0
    storage_sql 'Nullable(Int64)' advanced wide 0
    storage_sql 'Nullable(Int64)' advanced_chunked wide 1
    storage_sql 'LowCardinality(Nullable(String))' advanced wide 0
} | $CLICKHOUSE_CLIENT --multiquery > /dev/null

# Wire-format round-trips (Native non-flattened/flattened, RowBinary, RowBinaryWithNamesAndTypes)
# on representative non-Nullable, Nullable, and LowCardinality(Nullable) types.
function run_formats()
{
    local type=$1
    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP TABLE IF EXISTS dpt_src;
        DROP TABLE IF EXISTS dpt_rt_nat0;
        DROP TABLE IF EXISTS dpt_rt_nat1;
        DROP TABLE IF EXISTS dpt_rt_rb;
        DROP TABLE IF EXISTS dpt_rt_rbnt;
        CREATE TABLE dpt_src (id UInt64, j JSON(max_dynamic_paths=1, DEFAULT PATH TYPE $type)) ENGINE=Memory;
        INSERT INTO dpt_src VALUES (1, '{\"a\":1,\"b\":2,\"n\":{\"c\":3}}'), (2, '{\"b\":2,\"n\":{\"c\":3},\"a\":1}'), (3, '{\"b\":1}'), (4, '{\"a\":0,\"b\":1}');
        CREATE TABLE dpt_rt_nat0 AS dpt_src ENGINE=Memory;
        CREATE TABLE dpt_rt_nat1 AS dpt_src ENGINE=Memory;
        CREATE TABLE dpt_rt_rb AS dpt_src ENGINE=Memory;
        CREATE TABLE dpt_rt_rbnt AS dpt_src ENGINE=Memory;
    " > /dev/null

    $CLICKHOUSE_CLIENT --output_format_native_use_flattened_dynamic_and_json_serialization=0 --query "SELECT id, j FROM dpt_src ORDER BY id FORMAT Native" |
        $CLICKHOUSE_CLIENT --query "INSERT INTO dpt_rt_nat0 FORMAT Native"
    $CLICKHOUSE_CLIENT --output_format_native_use_flattened_dynamic_and_json_serialization=1 --query "SELECT id, j FROM dpt_src ORDER BY id FORMAT Native" |
        $CLICKHOUSE_CLIENT --query "INSERT INTO dpt_rt_nat1 FORMAT Native"
    $CLICKHOUSE_CLIENT --query "SELECT id, j FROM dpt_src ORDER BY id FORMAT RowBinary" |
        $CLICKHOUSE_CLIENT --query "INSERT INTO dpt_rt_rb FORMAT RowBinary"
    $CLICKHOUSE_CLIENT --query "SELECT id, j FROM dpt_src ORDER BY id FORMAT RowBinaryWithNamesAndTypes" |
        $CLICKHOUSE_CLIENT --query "INSERT INTO dpt_rt_rbnt FORMAT RowBinaryWithNamesAndTypes"

    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT throwIf(count() != 0, 'Native(0) changed values') FROM (
            (SELECT id, j, sipHash64(j) FROM dpt_rt_nat0 EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_src)
            UNION ALL
            (SELECT id, j, sipHash64(j) FROM dpt_src EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_rt_nat0)
        );
        SELECT throwIf(count() != 0, 'Native(1) changed values') FROM (
            (SELECT id, j, sipHash64(j) FROM dpt_rt_nat1 EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_src)
            UNION ALL
            (SELECT id, j, sipHash64(j) FROM dpt_src EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_rt_nat1)
        );
        SELECT throwIf(count() != 0, 'RowBinary changed values') FROM (
            (SELECT id, j, sipHash64(j) FROM dpt_rt_rb EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_src)
            UNION ALL
            (SELECT id, j, sipHash64(j) FROM dpt_src EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_rt_rb)
        );
        SELECT throwIf(count() != 0, 'RowBinaryWithNamesAndTypes changed values') FROM (
            (SELECT id, j, sipHash64(j) FROM dpt_rt_rbnt EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_src)
            UNION ALL
            (SELECT id, j, sipHash64(j) FROM dpt_src EXCEPT ALL SELECT id, j, sipHash64(j) FROM dpt_rt_rbnt)
        );
        DROP TABLE dpt_src;
        DROP TABLE dpt_rt_nat0;
        DROP TABLE dpt_rt_nat1;
        DROP TABLE dpt_rt_rb;
        DROP TABLE dpt_rt_rbnt;
    " > /dev/null
}

run_formats Int64
run_formats 'Nullable(Int64)'
run_formats 'LowCardinality(Nullable(String))'

# A duplicated dynamic path in the binary format must not append a second entry,
# which would make the runtime-path column longer than the enclosing JSON column. Default:
# reject; with type_json_skip_duplicated_paths=1 keep the first value.
function dup_row()
{
    printf '\x02\x01a\x01\x00\x00\x00\x00\x00\x00\x00\x01a\x02\x00\x00\x00\x00\x00\x00\x00'
}
$CLICKHOUSE_CLIENT --multiquery --query "DROP TABLE IF EXISTS dpt_dup; CREATE TABLE dpt_dup (x JSON(DEFAULT PATH TYPE Int64)) ENGINE=Memory"
dup_row | $CLICKHOUSE_CLIENT --query "INSERT INTO dpt_dup FORMAT RowBinary" 2>&1 | grep -o -m1 'Found duplicated path' || :
dup_row | $CLICKHOUSE_CLIENT --type_json_skip_duplicated_paths 1 --query "INSERT INTO dpt_dup FORMAT RowBinary"
$CLICKHOUSE_CLIENT --multiquery --query "SELECT x FROM dpt_dup; DROP TABLE dpt_dup"

# A duplicated typed path is skipped as well: its value has to be consumed, otherwise the next
# path is read from the middle of it. The row is `a` = 1, `a` = 2, `b` = 'x' (as `Dynamic`, then as `String`).
printf '\x03\x01a\x01\x01a\x02\x01b\x15\x01x' > "${CLICKHOUSE_TMP}/dpt_dup_typed.bin"
$CLICKHOUSE_LOCAL --type_json_skip_duplicated_paths 1 --query "SELECT x FROM file('${CLICKHOUSE_TMP}/dpt_dup_typed.bin', RowBinary, 'x JSON(a UInt8)')"
printf '\x03\x01a\x01\x01a\x02\x01b\x01x' > "${CLICKHOUSE_TMP}/dpt_dup_typed.bin"
$CLICKHOUSE_LOCAL --type_json_skip_duplicated_paths 1 --query "SELECT x FROM file('${CLICKHOUSE_TMP}/dpt_dup_typed.bin', RowBinary, 'x JSON(DEFAULT PATH TYPE String, a UInt8)')"
