#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The filters of `additional_table_filters` and the row policies of the source are added to the query of an incremental
# refresh only by the analyzer. A subquery in them, or a SQL function that expands into `joinGet`, reads another table,
# so the rows that the first refresh filtered out with the old contents of that table would never be reconsidered.

POLICY="policy_${CLICKHOUSE_DATABASE}_06564"
UDF="udf_${CLICKHOUSE_DATABASE}_06564"

$CLICKHOUSE_CLIENT --multiquery "
CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = Memory;
INSERT INTO src VALUES (1), (2);
"

echo "subquery in additional_table_filters"
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW mv1 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_table_filters = {'src': 'k IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.lookup)'}" 2>&1 | grep -o -m1 "references other tables"

echo "SQL function with joinGet in additional_table_filters"
$CLICKHOUSE_CLIENT --query "CREATE FUNCTION ${UDF} AS (x) -> joinGet('${CLICKHOUSE_DATABASE}.j', 'v', x)"
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW mv2 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_table_filters = {'src': '${UDF}(k) = 1'}" 2>&1 | grep -o -m1 "references another table"
$CLICKHOUSE_CLIENT --query "DROP FUNCTION ${UDF}"

echo "subquery in a row policy added after the view is created"
$CLICKHOUSE_CLIENT --multiquery "
CREATE MATERIALIZED VIEW mv3 REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src;
CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.src USING k IN (SELECT k FROM ${CLICKHOUSE_DATABASE}.lookup) TO CURRENT_USER;
SYSTEM REFRESH VIEW mv3;
"
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT VIEW mv3" 2>&1 | grep -o -m1 "references other tables"
$CLICKHOUSE_CLIENT --query "DROP ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.src"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM tgt"

echo "a subquery that does not read a table"
$CLICKHOUSE_CLIENT --multiquery "
CREATE MATERIALIZED VIEW mv4 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_table_filters = {'src': 'k IN (SELECT 2)'};
SYSTEM REFRESH VIEW mv4;
SYSTEM WAIT VIEW mv4;
SELECT k FROM tgt ORDER BY k;
"
