#!/usr/bin/env bash
# Under `analyzer_alias_hides_table_name` with `analyzer_compatibility_prefer_alias_over_subcolumn`, when the qualifier
# of a matcher is the table name of one side of a `JOIN` in the enclosing query and the alias of the other side, the
# enclosing query reads it from the aliased side (see `choseSideByQualifierAliasFromJoin`), whatever the order of the
# `JOIN` operands and `single_join_prefer_left_table` say. The probe that decides whether the inner table name is
# hidden must break the tie the same way, or the matcher would expand the inner table instead.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="\`${CLICKHOUSE_DATABASE}\`"

$CLICKHOUSE_CLIENT --analyzer_alias_hides_table_name 1 --analyzer_compatibility_prefer_alias_over_subcolumn 1 --multiquery "
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS ${DB};
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10);
CREATE TABLE ${DB} (t UInt64) ENGINE = Memory;
INSERT INTO ${DB} VALUES (1);

SELECT 'the aliased side is on the right';
SELECT ${DB}.t, (SELECT ${DB}.t.* FROM t AS c LIMIT 1)
FROM ${DB}.${DB}
INNER JOIN (SELECT tuple(100) AS t) AS ${DB} ON true;

SELECT 'the aliased side is on the left';
SELECT ${DB}.t, (SELECT ${DB}.t.* FROM t AS c LIMIT 1)
FROM (SELECT tuple(100) AS t) AS ${DB}
INNER JOIN ${DB}.${DB} ON true;

SELECT 'without the setting the qualifier addresses the inner table';
SELECT ${DB}.t, (SELECT ${DB}.t.* FROM t AS c LIMIT 1)
FROM ${DB}.${DB}
INNER JOIN (SELECT tuple(100) AS t) AS ${DB} ON true
SETTINGS analyzer_alias_hides_table_name = 0;

DROP TABLE ${DB};
DROP TABLE t;
"
