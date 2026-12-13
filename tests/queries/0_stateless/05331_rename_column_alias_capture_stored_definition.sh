#!/usr/bin/env bash
# RENAME COLUMN on tables that an older server stored with an alias in a constraint or a TTL
# (05331_rename_column_alias_capture covers the column defaults).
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

rm -rf "${WORKING_DIR}"
