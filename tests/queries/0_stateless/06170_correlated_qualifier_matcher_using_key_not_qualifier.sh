#!/usr/bin/env bash
# Under `analyzer_alias_hides_table_name` with `analyzer_compatibility_prefer_alias_over_subcolumn`, the qualifier
# `db.t` of a matcher names the column `t` of a side of a `JOIN` in the enclosing query, not the `USING` key `db`,
# even when the key has the name of the qualifier. The enclosing query reads it from the aliased side, so the probe
# that decides whether the inner table name is hidden must not treat it as the merged key, whatever the `USING` key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="\`${CLICKHOUSE_DATABASE}\`"

$CLICKHOUSE_CLIENT --analyzer_alias_hides_table_name 1 --analyzer_compatibility_prefer_alias_over_subcolumn 1 --multiquery "
DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS ${DB};
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10);
CREATE TABLE ${DB} (k UInt8, ${DB} UInt8, t UInt64) ENGINE = Memory;
INSERT INTO ${DB} VALUES (1, 1, 5);

SELECT 'USING the key named as the qualifier';
SELECT ${DB}.t, (SELECT ${DB}.t.* FROM t AS c LIMIT 1)
FROM ${DB}.${DB}
INNER JOIN (SELECT 1 AS k, 1 AS ${DB}, tuple(100) AS t) AS ${DB} USING (${DB});

SELECT 'LEFT JOIN USING the key named as the qualifier';
SELECT ${DB}.t, (SELECT ${DB}.t.* FROM t AS c LIMIT 1)
FROM ${DB}.${DB}
LEFT JOIN (SELECT 1 AS k, 1 AS ${DB}, tuple(100) AS t) AS ${DB} USING (${DB});

SELECT 'USING another key';
SELECT ${DB}.t, (SELECT ${DB}.t.* FROM t AS c LIMIT 1)
FROM ${DB}.${DB}
INNER JOIN (SELECT 1 AS k, 1 AS ${DB}, tuple(100) AS t) AS ${DB} USING (k);

DROP TABLE ${DB};
DROP TABLE t;
"
