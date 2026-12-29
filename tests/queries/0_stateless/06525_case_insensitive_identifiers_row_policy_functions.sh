#!/usr/bin/env bash
# Tags: no-darwin
# no-darwin: the file system is case-insensitive, and the two functions need separate files.
# A row policy is a stored definition: with `enable_case_insensitive_syntax` a function in it is still found by its written name,
# so a reader who creates a function whose name differs only in case does not change which rows the policy shows.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# SQL UDFs are global objects, so their names carry the database of the test.
written="${CLICKHOUSE_DATABASE}_IsMine"
lower=$(echo "$written" | tr '[:upper:]' '[:lower:]')

$CLICKHOUSE_CLIENT --query "
CREATE TABLE t (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1), (2);
CREATE FUNCTION $written AS (x) -> x = 1;
CREATE ROW POLICY ${CLICKHOUSE_DATABASE}_p ON t USING $written(id) AS permissive TO ALL;
"

echo "-- the function of the policy has an upper-case letter in its name"
$CLICKHOUSE_CLIENT --enable_case_insensitive_syntax 1 --query "SELECT id FROM t"

echo "-- a function whose name differs only in case does not replace it"
$CLICKHOUSE_CLIENT --query "CREATE FUNCTION $lower AS (x) -> 1"
$CLICKHOUSE_CLIENT --enable_case_insensitive_syntax 1 --query "SELECT id FROM t"
$CLICKHOUSE_CLIENT --enable_case_insensitive_syntax 1 --query "SELECT id FROM merge(currentDatabase(), '^t\$')"

$CLICKHOUSE_CLIENT --query "
DROP ROW POLICY ${CLICKHOUSE_DATABASE}_p ON t;
DROP FUNCTION $lower;
DROP FUNCTION $written;
DROP TABLE t;
"
