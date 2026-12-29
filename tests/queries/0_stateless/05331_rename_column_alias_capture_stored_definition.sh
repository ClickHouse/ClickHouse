#!/usr/bin/env bash
# RENAME COLUMN on tables that an older server stored with an alias in a constraint or a TTL
# (05331_rename_column_alias_capture covers the column defaults), of a column named like the
# table of `IN`, `joinGet` or `dictGet` in a TTL, which needs a fixed database name, and of a column on the right of `IN`
# in a default, which needs a SQL UDF.
#
# Such a definition can no longer be written through SQL, so the stored metadata of tables
# created without the aliases is edited into the form the older server wrote.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
CREATE DATABASE db;
CREATE TABLE db.t_constraint_lambda_alias (a Int64, arr Array(Int64), CONSTRAINT k CHECK arrayAll(x -> ((x + 1) > 0), arr) AND (a > 0)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE db.t_ttl_set_alias (d Date, key UInt64, c0 UInt64, c1 UInt64, value UInt64) ENGINE = MergeTree ORDER BY key TTL d + INTERVAL 1 YEAR GROUP BY key SET value = any(c0 + c1);
CREATE TABLE db.t_ttl_set_other_alias (d Date, key UInt64, c0 UInt64, c1 UInt64, value UInt64) ENGINE = MergeTree ORDER BY key TTL d + INTERVAL 1 YEAR GROUP BY key SET value = any(c0 + c1);
"

metadata() { grep -rl 'ENGINE = MergeTree' "${WORKING_DIR}" --include="$1.sql"; }
sed -i 's/x -> ((x + 1) > 0)/x -> ((x + 1 AS b) > 0)/' "$(metadata t_constraint_lambda_alias)"
sed -i 's/any(c0 + c1)/any((c0 AS c1) + c1)/' "$(metadata t_ttl_set_alias)"
sed -i 's/any(c0 + c1)/any((c0 AS z) + c1)/' "$(metadata t_ttl_set_other_alias)"
# Without this the renames below would run against definitions without the aliases.
cat "$(metadata t_constraint_lambda_alias)" "$(metadata t_ttl_set_alias)" "$(metadata t_ttl_set_other_alias)" \
    | grep -c -F -e 'x + 1 AS b' -e '(c0 AS c1) + c1' -e '(c0 AS z) + c1'

# The alias inside the lambda has the new name.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "ALTER TABLE db.t_constraint_lambda_alias RENAME COLUMN a TO b" 2>&1 \
    | grep -c -F 'Cannot rename column `a` to `b`: an expression of the table has an alias with one of these names'
# The name in the TTL GROUP BY SET expression meant the alias with the old name.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "ALTER TABLE db.t_ttl_set_alias RENAME COLUMN c1 TO v" 2>&1 \
    | grep -c -F 'Cannot rename column `c1` to `v`: an expression of the table has an alias with one of these names'

# An alias with another name does not stop the rename.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
ALTER TABLE db.t_ttl_set_other_alias RENAME COLUMN c1 TO v;
SELECT position(create_table_query, 'SET value = any((c0 AS z) + v)') > 0 FROM system.tables WHERE database = 'db' AND name = 't_ttl_set_other_alias';
"

# The table name of `id IN db.t_in_set` is a subquery: `id IN (SELECT * FROM db.t_in_set)`. The rename would make
# the TTL use the table `u`. The TTL keeps working.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
CREATE TABLE db.t_in_set (v UInt64) ENGINE = Set;
INSERT INTO db.t_in_set VALUES (1);
CREATE TABLE default.u (v UInt64) ENGINE = Set;
INSERT INTO default.u VALUES (2);
CREATE TABLE db.t_in_table (d DateTime, id UInt64, \`db.t_in_set\` UInt64) ENGINE = MergeTree ORDER BY tuple() TTL d WHERE id IN db.t_in_set SETTINGS share_nested_offsets = 0;
"
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "ALTER TABLE db.t_in_table RENAME COLUMN \`db.t_in_set\` TO u" 2>&1 \
    | grep -c -F 'Cannot rename column `db.t_in_set` to `u`: in an expression of the table, the name `db.t_in_set` is in a subquery'
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
INSERT INTO db.t_in_table VALUES ('2000-01-01 00:00:00', 1, 0), ('2000-01-01 00:00:00', 2, 0);
OPTIMIZE TABLE db.t_in_table FINAL;
SELECT id FROM db.t_in_table;
"

# The same for the table of `joinGet`.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
CREATE TABLE db.t_join (id UInt64, x UInt8) ENGINE = Join(ANY, LEFT, id);
INSERT INTO db.t_join VALUES (1, 1);
CREATE TABLE default.v (id UInt64, x UInt8) ENGINE = Join(ANY, LEFT, id);
INSERT INTO default.v VALUES (2, 1);
CREATE TABLE db.t_join_get (d DateTime, id UInt64, \`db.t_join\` UInt64) ENGINE = MergeTree ORDER BY tuple() TTL d WHERE joinGet(db.t_join, 'x', id) = 1 SETTINGS share_nested_offsets = 0;
"
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "ALTER TABLE db.t_join_get RENAME COLUMN \`db.t_join\` TO v" 2>&1 \
    | grep -c -F 'Cannot rename column `db.t_join` to `v`: in an expression of the table, the name `db.t_join` is in a subquery or is the name of a table'
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
INSERT INTO db.t_join_get VALUES ('2000-01-01 00:00:00', 1, 0), ('2000-01-01 00:00:00', 2, 0);
OPTIMIZE TABLE db.t_join_get FINAL;
SELECT id FROM db.t_join_get;
"

# And for the dictionary of `dictGet`.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
CREATE DICTIONARY db.t_dict (id UInt64, x UInt8) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toUInt8(1) AS x')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY default.w (id UInt64, x UInt8) PRIMARY KEY id SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(2) AS id, toUInt8(1) AS x')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE db.t_dict_get (d DateTime, id UInt64, \`db.t_dict\` UInt64) ENGINE = MergeTree ORDER BY tuple() TTL d WHERE dictGet(db.t_dict, 'x', id) = 1 SETTINGS share_nested_offsets = 0;
"
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "ALTER TABLE db.t_dict_get RENAME COLUMN \`db.t_dict\` TO w" 2>&1 \
    | grep -c -F 'Cannot rename column `db.t_dict` to `w`: in an expression of the table, the name `db.t_dict` is in a subquery or is the name of a table'
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
INSERT INTO db.t_dict_get VALUES ('2000-01-01 00:00:00', 1, 0), ('2000-01-01 00:00:00', 2, 0);
OPTIMIZE TABLE db.t_dict_get FINAL;
SELECT id FROM db.t_dict_get;
"

# A SQL UDF writes `a IN arr` into a default unqualified, and there `arr` is the array column, so it is renamed.
$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
CREATE FUNCTION member AS (x, ys) -> x IN ys;
CREATE TABLE db.t_in_column (a UInt8, arr Array(UInt8), b UInt8 ALIAS member(a, arr), c UInt8 DEFAULT member(a, arr)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO db.t_in_column (a, arr) VALUES (1, [1, 2]), (3, [1, 2]);
ALTER TABLE db.t_in_column RENAME COLUMN arr TO vals;
INSERT INTO db.t_in_column (a, vals) VALUES (5, [5]), (6, [5]);
SELECT a, b, c FROM db.t_in_column ORDER BY a;
"

rm -rf "${WORKING_DIR}"
