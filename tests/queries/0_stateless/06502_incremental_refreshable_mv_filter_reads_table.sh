#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The filters of `additional_table_filters` and `additional_result_filter` and the row policies of the source are added
# to the query of an incremental refresh only by the analyzer. An `IN table` in them reads another table, so the rows
# that the first refresh filtered out with the old contents of that table would never be reconsidered: such a view is rejected.

POLICY="policy_${CLICKHOUSE_DATABASE}_06502"

$CLICKHOUSE_CLIENT --multiquery "
CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = Memory;
INSERT INTO src VALUES (1), (2);
"

echo "additional_table_filters by short name"
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW mv1 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_table_filters = {'src': 'k IN lookup'}" 2>&1 | grep -o -m1 "references another table"

echo "additional_table_filters by full name"
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW mv2 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_table_filters = {'${CLICKHOUSE_DATABASE}.src': 'k IN ${CLICKHOUSE_DATABASE}.lookup'}" 2>&1 | grep -o -m1 "references another table"

echo "additional_table_filters from the session"
$CLICKHOUSE_CLIENT --additional_table_filters "{'src': 'joinGet(\'x\', \'y\', k) = 1'}" --query "
CREATE MATERIALIZED VIEW mv3 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src" 2>&1 | grep -o -m1 "references another table"

echo "additional_result_filter"
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW mv4 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_result_filter = 'k IN lookup'" 2>&1 | grep -o -m1 "references another table"

echo "row policy"
$CLICKHOUSE_CLIENT --query "CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.src USING k IN ${CLICKHOUSE_DATABASE}.lookup TO CURRENT_USER"
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW mv5 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src" 2>&1 | grep -o -m1 "references another table"
$CLICKHOUSE_CLIENT --query "DROP ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.src"

echo "a filter that does not read another table"
$CLICKHOUSE_CLIENT --multiquery "
CREATE MATERIALIZED VIEW mv6 REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
    AS SELECT k FROM src SETTINGS additional_table_filters = {'src': 'k IN (2, 3)'};
SYSTEM REFRESH VIEW mv6;
SYSTEM WAIT VIEW mv6;
SELECT k FROM tgt ORDER BY k;
DROP TABLE mv6;
"
