#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# An `ssd_cache` dictionary removes its cache file when it is dropped, detached, replaced or fails to load,
# but never the file of another dictionary with the same PATH. A symlink at the path is kept, its target is removed.

files="$CLICKHOUSE_USER_FILES/${CLICKHOUSE_DATABASE}"
trap 'rm -f "${CLICKHOUSE_USER_FILES:?}/${CLICKHOUSE_DATABASE:?}"_*.bin' EXIT

function state()
{
    local f="${files}_$1.bin"
    if [ -e "$f" ]; then echo "$1: $(wc -c < "$f")"; else echo "$1: absent"; fi
}

# The handler of a previous connection may still be releasing the dictionary.
function state_after_drop()
{
    local f="${files}_$1.bin"
    for _ in {1..100}; do [ -e "$f" ] || break; sleep 0.2; done
    state "$1"
}

function dictionary()
{
    echo "CREATE $1 DICTIONARY $2 (id UInt64, value UInt64 DEFAULT 0) PRIMARY KEY id
        SOURCE(CLICKHOUSE(TABLE '$3')) LIFETIME(MIN 1000 MAX 2000)
        LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 65536 WRITE_BUFFER_SIZE 4096 PATH '${files}_$4'))"
}

$CLICKHOUSE_CLIENT --query="
    CREATE TABLE src_a (id UInt64, value UInt64) ENGINE = TinyLog;
    CREATE TABLE src_b (id UInt64, value UInt64) ENGINE = TinyLog;
    CREATE TABLE src_c (key String, value UInt64) ENGINE = TinyLog;
    INSERT INTO src_a SELECT number, 1000 + number FROM numbers(500);
    INSERT INTO src_b SELECT number, 9000000 + number FROM numbers(500);
    INSERT INTO src_c SELECT toString(number), 1000 + number FROM numbers(500);
"

echo "-- drop"
state drop
state drop_complex
$CLICKHOUSE_CLIENT --query="
    $(dictionary '' d_drop src_a drop);
    CREATE DICTIONARY d_drop_complex (key String, value UInt64 DEFAULT 0) PRIMARY KEY key
        SOURCE(CLICKHOUSE(TABLE 'src_c')) LIFETIME(MIN 1000 MAX 2000)
        LAYOUT(COMPLEX_KEY_SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 65536 WRITE_BUFFER_SIZE 4096 PATH '${files}_drop_complex'));
    SELECT sum(dictGet('d_drop', 'value', number)) FROM numbers(500) FORMAT Null;
    SELECT sum(dictGet('d_drop_complex', 'value', tuple(toString(number)))) FROM numbers(500) FORMAT Null;
    SELECT dictGet('d_drop', 'value', toUInt64(7)), dictGet('d_drop_complex', 'value', tuple('7'));
"
state drop
state drop_complex
$CLICKHOUSE_CLIENT --query="DROP DICTIONARY d_drop; DROP DICTIONARY d_drop_complex;"
state_after_drop drop
state_after_drop drop_complex

echo "-- detach"
$CLICKHOUSE_CLIENT --query="
    $(dictionary '' d_detach src_a detach);
    SELECT sum(dictGet('d_detach', 'value', number)) FROM numbers(500) FORMAT Null;
    SELECT dictGet('d_detach', 'value', toUInt64(7));
"
state detach
$CLICKHOUSE_CLIENT --query="DETACH DICTIONARY d_detach"
state_after_drop detach
$CLICKHOUSE_CLIENT --query="ATTACH DICTIONARY d_detach; SELECT dictGet('d_detach', 'value', toUInt64(8));"
state detach
$CLICKHOUSE_CLIENT --query="DROP DICTIONARY d_detach"
state_after_drop detach

echo "-- reload"
$CLICKHOUSE_CLIENT --query="
    $(dictionary '' d_reload src_a reload);
    SELECT sum(dictGet('d_reload', 'value', number)) FROM numbers(500) FORMAT Null;
    SELECT dictGet('d_reload', 'value', toUInt64(7));
"
state reload
$CLICKHOUSE_CLIENT --query="SYSTEM RELOAD DICTIONARY d_reload; SELECT dictGet('d_reload', 'value', toUInt64(8));"
state reload
$CLICKHOUSE_CLIENT --query="$(dictionary 'OR REPLACE' d_reload src_a reload); SELECT dictGet('d_reload', 'value', toUInt64(9));"
state reload
$CLICKHOUSE_CLIENT --query="$(dictionary 'OR REPLACE' d_reload src_a reload_moved); SELECT dictGet('d_reload', 'value', toUInt64(10));"
state_after_drop reload
state reload_moved
$CLICKHOUSE_CLIENT --query="DROP DICTIONARY d_reload"
state_after_drop reload_moved

echo "-- symlink"
ln -s "${CLICKHOUSE_DATABASE}_link_target.bin" "${files}_link.bin"
state link_target
$CLICKHOUSE_CLIENT --query="
    $(dictionary '' d_link src_a link);
    SELECT dictGet('d_link', 'value', toUInt64(7));
"
state link_target
$CLICKHOUSE_CLIENT --query="DROP DICTIONARY d_link"
state_after_drop link_target
[ -L "${files}_link.bin" ] && echo "symlink kept"

echo "-- same path, the older dictionary is dropped"
$CLICKHOUSE_CLIENT --query="
    $(dictionary '' dict_a src_a shared);
    $(dictionary '' dict_b src_b shared);
    SELECT sum(dictGet('dict_a', 'value', number)) FROM numbers(500) FORMAT Null;
    SELECT sum(dictGet('dict_b', 'value', number)) FROM numbers(500) FORMAT Null;
    -- Only the caches can answer from here on.
    TRUNCATE TABLE src_a; TRUNCATE TABLE src_b;
    DROP DICTIONARY dict_a;
    SELECT countIf(dictGet('dict_b', 'value', number) != 9000000 + number) FROM numbers(500);
"
state shared
$CLICKHOUSE_CLIENT --query="DROP DICTIONARY dict_b"
state_after_drop shared

echo "-- same path, the newer dictionary is dropped"
$CLICKHOUSE_CLIENT --query="
    INSERT INTO src_a SELECT number, 1000 + number FROM numbers(500);
    INSERT INTO src_b SELECT number, 9000000 + number FROM numbers(500);
    $(dictionary '' dict_c src_a shared2);
    $(dictionary '' dict_d src_b shared2);
    SELECT sum(dictGet('dict_c', 'value', number)) FROM numbers(500) FORMAT Null;
    SELECT sum(dictGet('dict_d', 'value', number)) FROM numbers(500) FORMAT Null;
    TRUNCATE TABLE src_a; TRUNCATE TABLE src_b;
    DROP DICTIONARY dict_d;
    SELECT countIf(dictGet('dict_c', 'value', number) != 1000 + number) FROM numbers(500);
"
state_after_drop shared2
$CLICKHOUSE_CLIENT --query="DROP DICTIONARY dict_c"
state shared2

echo "-- failed load"
$CLICKHOUSE_CLIENT --query="
    CREATE DICTIONARY d_null (id UInt64, value UInt64 DEFAULT 0) PRIMARY KEY id SOURCE(NULL()) LIFETIME(0)
        LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 65536 WRITE_BUFFER_SIZE 4096 PATH '${files}_null'));
"
$CLICKHOUSE_CLIENT --query="SYSTEM RELOAD DICTIONARY d_null" 2>&1 | grep -o -m1 'UNSUPPORTED_METHOD'
state null
