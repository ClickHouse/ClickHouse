#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the Snappy library

# The files of kdb+ that are compressed with Snappy: written, appended to, and read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    INSERT INTO FUNCTION kdb('$DIR/t', SETTINGS compression_method = 'snappy')
        SELECT number AS id, toLowCardinality('s' || toString(number % 100)) AS sym, repeat('x', number % 50) AS str, range(number % 10) AS arr
        FROM numbers(50000);
    INSERT INTO FUNCTION kdb('$DIR/t')
        SELECT number AS id, toLowCardinality('s' || toString(number % 100)) AS sym, repeat('x', number % 50) AS str, range(number % 10) AS arr
        FROM numbers(50000, 10005);

    SELECT count(), sum(id), sum(cityHash64(sym)), sum(length(str)), sum(arraySum(arr)) FROM kdb('$DIR/t');
    SELECT count(), sum(id), sum(cityHash64(sym)), sum(length(str)), sum(arraySum(arr)) FROM
    (
        SELECT number AS id, 's' || toString(number % 100) AS sym, repeat('x', number % 50) AS str, range(number % 10) AS arr FROM numbers(60005)
    );
    SELECT * FROM kdb('$DIR/t') WHERE id IN (0, 49999, 50000, 60004) ORDER BY id;
"

for file in id sym str 'str#' arr 'arr#'
do
    [ "$(od -An -c -N8 "$DIR/t/$file" | tr -d ' \n')" = "kxzipped" ] && echo "$file compressed" || echo "$file plain"
done | tr '\n' ',' | sed 's/,$/\n/'

rm -rf "$DIR"
