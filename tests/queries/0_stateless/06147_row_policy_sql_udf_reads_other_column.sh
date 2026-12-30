#!/usr/bin/env bash

# A row policy is applied as a standalone expression to a table read through `Merge`.
# Its SQL UDF reads a column that is not an argument of the UDF.
# https://github.com/ClickHouse/ClickHouse/pull/140300#discussion_r4891374837

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# SQL functions are global, so the name is unique for the database of the test.
FUNCTION_NAME="policy_udf_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -n -q "
DROP FUNCTION IF EXISTS ${FUNCTION_NAME};
CREATE TABLE a (x UInt64, y UInt64) ENGINE = Memory;
INSERT INTO a VALUES (1, 0), (1, 1), (1, 2);
CREATE TABLE m AS a ENGINE = Merge(currentDatabase(), '^a\$');
CREATE FUNCTION ${FUNCTION_NAME} AS u -> u + y;
CREATE ROW POLICY p ON a USING ${FUNCTION_NAME}(x) > 1 TO ALL;

SELECT x, y FROM a ORDER BY x, y;
SELECT x, y FROM m ORDER BY x, y;

DROP ROW POLICY p ON a;
DROP FUNCTION ${FUNCTION_NAME};
DROP TABLE m;
DROP TABLE a;
"
