#!/usr/bin/env bash

# The compressed files of kdb+: every method that does not need a library, written, appended to, and read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

# The rows from `$1` on, `$2` of them.
function rows()
{
    echo "SELECT number AS id, toLowCardinality('s' || toString(number % 100)) AS sym, number / 8 AS price,
        repeat('x', number % 50) AS str, range(number % 10) AS arr, toDate32('2020-01-01') + number % 1000 AS d
        FROM numbers($1, $2)"
}

function checksum()
{
    echo "SELECT count(), sum(id), sum(cityHash64(sym)), sum(price), sum(length(str)), sum(arraySum(arr)), sum(toInt32(d)) FROM $1"
}

# The first eight bytes of a compressed file.
function is_compressed()
{
    [ "$(od -An -c -N8 "$1" | tr -d ' \n')" = "kxzipped" ] && echo "compressed" || echo "plain"
}

echo "--- No compression"
$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/none') $(rows 0 50000);
    INSERT INTO FUNCTION kdb('$DIR/none') $(rows 50000 10000);
    INSERT INTO FUNCTION kdb('$DIR/none') $(rows 60000 5);
    $(checksum "kdb('$DIR/none')");
    $(checksum "($(rows 0 60005))");
"
for file in .d id sym price str 'str#' arr 'arr#' d
do
    echo "$file $(is_compressed "$DIR/none/$file")"
done | tr '\n' ',' | sed 's/,$/\n/'

for method in q gzip lz4 zstd
do
    echo "--- $method"
    $CLICKHOUSE_CLIENT --enable_kdb 1 -q "
        INSERT INTO FUNCTION kdb('$DIR/$method', SETTINGS compression_method = '$method') $(rows 0 50000);
        $(checksum "kdb('$DIR/$method')");
        -- A file that already exists keeps its compression: neither the method nor the level of the query is used for it.
        INSERT INTO FUNCTION kdb('$DIR/$method') $(rows 50000 10000);
        INSERT INTO FUNCTION kdb('$DIR/$method', SETTINGS compression_method = 'gzip', compression_level = 1) $(rows 60000 5);
        $(checksum "kdb('$DIR/$method')");
        SELECT id, sym, price, str, arr, d FROM kdb('$DIR/$method') WHERE id IN (0, 49999, 50000, 60004) ORDER BY id;
    "
    for file in .d id sym price str 'str#' arr 'arr#' d
    do
        echo "$file $(is_compressed "$DIR/$method/$file")"
    done | tr '\n' ',' | sed 's/,$/\n/'
    # The strings are of one letter: every method makes the file of them smaller.
    [ "$(stat -c %s "$DIR/$method/str#")" -lt "$(stat -c %s "$DIR/none/str#")" ] && echo "smaller" || echo "not smaller"
done

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The settings of the engine';
    CREATE TABLE t (id Int64, s String) ENGINE = KDB('$DIR/t') SETTINGS compression_method = 'zstd', compression_level = 19, compression_block_size = 4096;
    INSERT INTO t SELECT number, toString(number) FROM numbers(30000);
    INSERT INTO t SELECT number, toString(number) FROM numbers(30000, 30000);
    SELECT count(), sum(id), sum(length(s)) FROM t;
    SELECT replaceRegexpOne(engine_full, 'KDB\\\\(.*\\\\)', 'KDB(...)') FROM system.tables WHERE database = currentDatabase() AND name = 't';
    DROP TABLE t;

    SELECT '--- The settings that cannot be';
    INSERT INTO FUNCTION kdb('$DIR/bad', SETTINGS compression_method = 'brotli') SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/bad', SETTINGS compression_method = 'gzip', compression_level = 10) SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/bad', SETTINGS compression_method = 'zstd', compression_level = 1000) SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/bad', SETTINGS compression_method = 'lz4', compression_block_size = 5000) SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/bad', SETTINGS compression_method = 'lz4', compression_block_size = 2097152) SELECT 1 AS x; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION kdb('$DIR/bad', SETTINGS no_such_setting = 'lz4') SELECT 1 AS x; -- { serverError UNKNOWN_SETTING }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/bad') SETTINGS compression_method = 'brotli'; -- { serverError BAD_ARGUMENTS }
    CREATE TABLE bad (x Int64) ENGINE = KDB('$DIR/bad') SETTINGS no_such_setting = 'lz4'; -- { serverError UNKNOWN_SETTING }
    SELECT count() FROM kdb('$DIR/bad'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
"

rm -rf "$DIR"
