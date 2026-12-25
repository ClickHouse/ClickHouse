#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A UDF with a lower-case name wins over the built-in function whose name differs from it only in case, and its call
# is not handled as a call of that built-in function. UDFs are global, so `clickhouse-local` is used.
$CLICKHOUSE_LOCAL --enable_case_insensitive_syntax 1 --multiquery "
CREATE FUNCTION notin AS (x, y) -> x + y;
CREATE FUNCTION multiif AS (x, y, z) -> x + y + z;
CREATE FUNCTION dictget AS (x, y) -> x + y;
CREATE FUNCTION countif AS x -> 7;
CREATE FUNCTION argmax AS (x, y) -> x;
CREATE FUNCTION lengthutf8 AS (x, y) -> x + y;
CREATE FUNCTION trydecrypt AS (a, b, c) -> concat(a, b, c);

SELECT notin(1, 2), multiif(0, 2, 3), dictget(number, 1), countif(*) FROM numbers(1);
SELECT argmax(toTypeName(number), 1) FROM numbers(2) GROUP BY number WITH ROLLUP ORDER BY ALL LIMIT 1 SETTINGS group_by_use_nulls = 1;
SELECT lengthutf8(1, 2), arrayMap(lengthutf8, [1], [2]);
SELECT trydecrypt('a', 'b', 'c');
CREATE FUNCTION arraymap AS (x, y) -> y;
SELECT arraymap(lengthutf8(1, 2), 5);
"

$CLICKHOUSE_LOCAL --enable_case_insensitive_syntax 1 --multiquery "
SELECT '-- the delimiter parameter replaced by the separator argument does not define an alias';
SELECT groupConcatIf(1 AS a)(toString(number), ',', number > 0), 2 AS a FROM numbers(3);
SELECT '-- the same arguments are hidden as with the setting off';
SELECT tryDecrypt('aes-128-ecb', 'plain', 'SECRETKEY1234567') FORMAT TSVWithNames;
SELECT '-- a table created with the setting on gets lower-case column names, a view keeps the written ones';
CREATE TABLE t ENGINE = Memory AS SELECT toString(number), sumIf(number, 1) FROM numbers(1) GROUP BY number;
CREATE VIEW v AS SELECT toString(number) FROM numbers(1);
SELECT table, name FROM system.columns WHERE database = currentDatabase() AND table IN ('t', 'v') ORDER BY ALL;
"
