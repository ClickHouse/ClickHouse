#!/usr/bin/env bash
# Under `analyzer_alias_hides_table_name` with `analyzer_compatibility_prefer_alias_over_subcolumn`, the probe of an
# enclosing query prunes the sides of a `JOIN` as `tryResolveIdentifierFromJoin` does: a compound identifier whose
# first part is the alias of one side is read only from that side. A column of the other side named by the whole
# identifier must not decide the reading, e.g. by `single_join_prefer_left_table`, or the matcher would expand the
# inner table although the enclosing query reads the qualifier from the other side, and the answer would depend on
# the order of the `JOIN` operands.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --analyzer_alias_hides_table_name 1 --analyzer_compatibility_prefer_alias_over_subcolumn 1 --multiquery "
DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10);

SELECT 'the side named by the qualifier is on the right';
SELECT l.\`${CLICKHOUSE_DATABASE}.t\`, \`${CLICKHOUSE_DATABASE}\`.t, (SELECT \`${CLICKHOUSE_DATABASE}\`.t.* FROM t AS c LIMIT 1)
FROM (SELECT 1 AS \`${CLICKHOUSE_DATABASE}.t\`) AS l
INNER JOIN (SELECT tuple(100) AS t) AS \`${CLICKHOUSE_DATABASE}\` ON true;

SELECT 'the side named by the qualifier is on the left';
SELECT l.\`${CLICKHOUSE_DATABASE}.t\`, \`${CLICKHOUSE_DATABASE}\`.t, (SELECT \`${CLICKHOUSE_DATABASE}\`.t.* FROM t AS c LIMIT 1)
FROM (SELECT tuple(100) AS t) AS \`${CLICKHOUSE_DATABASE}\`
INNER JOIN (SELECT 1 AS \`${CLICKHOUSE_DATABASE}.t\`) AS l ON true;

SELECT 'without the setting the qualifier addresses the inner table';
SELECT l.\`${CLICKHOUSE_DATABASE}.t\`, \`${CLICKHOUSE_DATABASE}\`.t, (SELECT \`${CLICKHOUSE_DATABASE}\`.t.* FROM t AS c LIMIT 1)
FROM (SELECT 1 AS \`${CLICKHOUSE_DATABASE}.t\`) AS l
INNER JOIN (SELECT tuple(100) AS t) AS \`${CLICKHOUSE_DATABASE}\` ON true
SETTINGS analyzer_alias_hides_table_name = 0;

DROP TABLE t;
"
