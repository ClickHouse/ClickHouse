#!/usr/bin/env bash
# Tags: no-ordinary-database
# no-ordinary-database: the inner table of a materialized view is named `.inner_id.<uuid>` only in Atomic databases.

# RESTORE with allow_different_table_def compares the SimpleAggregateFunction functions of the backup with those of the
# inner table of a materialized view, into which its data is restored.
# An Alias, which receives no data, is not compared.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -m --query "
CREATE TABLE input_src (k UInt8, s UInt64) ENGINE = Null;
CREATE TABLE input_dst (k UInt8, s UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW src_mv (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k
AS SELECT k, sum(s) AS s FROM input_src GROUP BY k;
CREATE MATERIALIZED VIEW dst_inner_max (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k
AS SELECT k, sum(s) AS s FROM input_dst GROUP BY k;
CREATE MATERIALIZED VIEW dst_inner_sum (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k
AS SELECT k, max(s) AS s FROM input_dst GROUP BY k;
CREATE MATERIALIZED VIEW dst_rmv_inner_max REFRESH EVERY 1 YEAR APPEND (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = AggregatingMergeTree ORDER BY k EMPTY AS SELECT k, sum(s) AS s FROM input_dst GROUP BY k;
CREATE MATERIALIZED VIEW dst_rmv_inner_sum REFRESH EVERY 1 YEAR APPEND (k UInt8, s SimpleAggregateFunction(max, UInt64))
ENGINE = AggregatingMergeTree ORDER BY k EMPTY AS SELECT k, max(s) AS s FROM input_dst GROUP BY k;
INSERT INTO input_src VALUES (1, 10), (1, 20);
OPTIMIZE TABLE src_mv FINAL;
"

inner_max=".inner_id.$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'dst_inner_max'")"
inner_sum=".inner_id.$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'dst_inner_sum'")"
rmv_inner_max=".inner_id.$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'dst_rmv_inner_max'")"
rmv_inner_sum=".inner_id.$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'dst_rmv_inner_sum'")"

# The view keeps its own column types when its inner table is changed.
${CLICKHOUSE_CLIENT} -m --query "
ALTER TABLE \`$inner_max\` MODIFY COLUMN s UInt64;
ALTER TABLE \`$inner_max\` MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
ALTER TABLE \`$inner_sum\` MODIFY COLUMN s UInt64;
ALTER TABLE \`$inner_sum\` MODIFY COLUMN s SimpleAggregateFunction(sum, UInt64);
ALTER TABLE \`$rmv_inner_max\` MODIFY COLUMN s UInt64;
ALTER TABLE \`$rmv_inner_max\` MODIFY COLUMN s SimpleAggregateFunction(max, UInt64);
ALTER TABLE \`$rmv_inner_sum\` MODIFY COLUMN s UInt64;
ALTER TABLE \`$rmv_inner_sum\` MODIFY COLUMN s SimpleAggregateFunction(sum, UInt64);
BACKUP TABLE src_mv TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') FORMAT Null;
"

# The view says sum, its inner table aggregates by max: refused, nothing is restored.
out=$(${CLICKHOUSE_CLIENT} --query "RESTORE TABLE src_mv AS dst_inner_max FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1 FORMAT Null" 2>&1)
echo "$out" | grep -o -m1 "CANNOT_RESTORE_TABLE"
echo "inner table in the message: $(echo "$out" | grep -c -F -e "$inner_max" -e "SimpleAggregateFunction(max, UInt64)")"
${CLICKHOUSE_CLIENT} --query "SELECT 'inner max', count() FROM \`$inner_max\`"

# The view says max, its inner table aggregates by sum: restored.
${CLICKHOUSE_CLIENT} -m --query "
RESTORE TABLE src_mv AS dst_inner_sum FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO \`$inner_sum\` VALUES (1, 25);
OPTIMIZE TABLE \`$inner_sum\` FINAL;
SELECT 'inner sum', * FROM \`$inner_sum\`;
"

# The same for refreshable views with APPEND, whose inner table keeps the restored data.
out=$(${CLICKHOUSE_CLIENT} --query "RESTORE TABLE src_mv AS dst_rmv_inner_max FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1 FORMAT Null" 2>&1)
echo "$out" | grep -o -m1 "CANNOT_RESTORE_TABLE"
echo "inner table in the message: $(echo "$out" | grep -c -F -e "$rmv_inner_max" -e "SimpleAggregateFunction(max, UInt64)")"
${CLICKHOUSE_CLIENT} --query "SELECT 'refreshable inner max', count() FROM \`$rmv_inner_max\`"

${CLICKHOUSE_CLIENT} -m --query "
RESTORE TABLE src_mv AS dst_rmv_inner_sum FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1 FORMAT Null;
INSERT INTO \`$rmv_inner_sum\` VALUES (1, 25);
OPTIMIZE TABLE \`$rmv_inner_sum\` FINAL;
SELECT 'refreshable inner sum', * FROM \`$rmv_inner_sum\`;
"

# No data is restored into an Alias, so the functions of its target are not compared: the restore fails on the data.
${CLICKHOUSE_CLIENT} -m --query "
CREATE TABLE alias_target_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE alias_to_max ENGINE = Alias(alias_target_max);
"
out=$(${CLICKHOUSE_CLIENT} --query "RESTORE TABLE src_mv AS alias_to_max FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1 FORMAT Null" 2>&1)
echo "$out" | grep -o -m1 "must be empty"
echo "SimpleAggregateFunction in the message: $(echo "$out" | grep -c -F "SimpleAggregateFunction")"
${CLICKHOUSE_CLIENT} --query "SELECT 'alias target', count() FROM alias_target_max"

# The same when an Alias replaces the inner table of a materialized view (an Atomic database of its own: the Alias
# needs the inner table's UUID).
alias_db="${CLICKHOUSE_DATABASE}_alias_inner"
${CLICKHOUSE_CLIENT} -m --query "
CREATE DATABASE \`$alias_db\` ENGINE = Atomic;
CREATE TABLE \`$alias_db\`.input (k UInt8, s UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW \`$alias_db\`.dst_inner_alias (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = AggregatingMergeTree ORDER BY k AS SELECT k, sum(s) AS s FROM \`$alias_db\`.input GROUP BY k;
"
alias_inner=".inner_id.$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = '$alias_db' AND name = 'dst_inner_alias'")"
alias_inner_uuid=$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = '$alias_db' AND name = '$alias_inner'")
${CLICKHOUSE_CLIENT} -m --query "
DROP TABLE \`$alias_db\`.\`$alias_inner\` SYNC;
CREATE TABLE \`$alias_db\`.\`$alias_inner\` UUID '$alias_inner_uuid' ENGINE = Alias('${CLICKHOUSE_DATABASE}', 'alias_target_max');
"
out=$(${CLICKHOUSE_CLIENT} --query "RESTORE TABLE src_mv AS \`$alias_db\`.dst_inner_alias FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS allow_different_table_def = 1 FORMAT Null" 2>&1)
echo "$out" | grep -o -m1 "must be empty"
echo "SimpleAggregateFunction in the message: $(echo "$out" | grep -c -F "SimpleAggregateFunction")"
${CLICKHOUSE_CLIENT} --query "SELECT 'inner alias target', count() FROM alias_target_max"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE \`$alias_db\`"

${CLICKHOUSE_CLIENT} -m --query "
DROP TABLE alias_to_max;
DROP TABLE alias_target_max;
DROP VIEW dst_rmv_inner_sum;
DROP VIEW dst_rmv_inner_max;
DROP VIEW dst_inner_sum;
DROP VIEW dst_inner_max;
DROP VIEW src_mv;
DROP TABLE input_dst;
DROP TABLE input_src;
"
