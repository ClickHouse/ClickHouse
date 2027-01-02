#!/usr/bin/env bash

# Under `analyzer_alias_hides_table_name`, the name of an aliased table expression is hidden from a qualifier when an
# enclosing query carries that name. With `enable_table_namespaces`, the name of a table can be a path such as `ns.t`
# that a qualifier spells in several parts, with or without the database. The enclosing query has to be matched the
# same way, otherwise the correlated predicate silently becomes a comparison of the inner row with itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --enable_table_namespaces 1 --analyzer_alias_hides_table_name 1 -n -q "
DROP TABLE IF EXISTS \`ns.t\`;
CREATE TABLE \`ns.t\` (val UInt64) ENGINE = Memory;
INSERT INTO \`ns.t\` VALUES (10), (20), (30);

SELECT 'database and table path';
SELECT count() FROM ${DB}.ns.t WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ${DB}.ns.t.val);
SELECT 'database and quoted table name';
SELECT count() FROM ${DB}.ns.t WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ${DB}.\`ns.t\`.val);
SELECT 'table path';
SELECT count() FROM ${DB}.ns.t WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ns.t.val);
SELECT 'table path, the name is not hidden';
SELECT count() FROM ${DB}.ns.t WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ns.t.val) SETTINGS analyzer_alias_hides_table_name = 0;
SELECT 'table path, the outer table has an alias';
SELECT count() FROM ${DB}.ns.t AS o WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ns.t.val);

DROP TABLE IF EXISTS ns;
CREATE TABLE ns (t Tuple(val UInt64)) ENGINE = Memory;
INSERT INTO ns VALUES ((10));

SELECT 'outer tuple column qualified by database and table';
SELECT count() FROM ${DB}.ns WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ${DB}.ns.t.val);
SELECT 'outer tuple column qualified by table';
SELECT count() FROM ${DB}.ns WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > ns.t.val);
SELECT 'outer tuple column qualified by the alias of the outer table';
SELECT count() FROM ${DB}.ns AS o WHERE EXISTS (SELECT 1 FROM ${DB}.ns.t AS c WHERE c.val > o.t.val);

TRUNCATE TABLE ns;
INSERT INTO ns VALUES ((100));
SELECT 'matcher of an outer tuple column qualified by database and table';
SELECT (SELECT ${DB}.ns.t.* FROM ${DB}.ns.t AS c LIMIT 1) FROM ${DB}.ns SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

DROP TABLE ns;
DROP TABLE \`ns.t\`;
"
