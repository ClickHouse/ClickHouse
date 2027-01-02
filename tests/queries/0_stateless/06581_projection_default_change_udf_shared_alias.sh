#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a SQL UDF is created on one server only, and the other replicas of the database could not run the DDL that uses it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A SQL UDF that is passed by its name to a higher-order function can use an alias that the default of another column defines.
# The check of a change of a default finds the alias: a change of an unrelated default is allowed, and a change of the default
# that defines the alias is rejected.

# The names of SQL UDFs are global: make them different in parallel runs of the test.
f="f_06581_${CLICKHOUSE_DATABASE}"
g="g_06581_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS t_06581;
DROP FUNCTION IF EXISTS $g;
DROP FUNCTION IF EXISTS $f;
CREATE FUNCTION $f AS v -> v + shared;
CREATE FUNCTION $g AS w -> arrayMap($f, [w])[1];

-- 'other' is a parameter of the lambdas, not the column. The parameters 'v' and 'w' of the functions are not the aliases 'v' and 'w'.
CREATE TABLE t_06581
(
    id UInt64,
    x UInt64 DEFAULT ((id + 1 AS shared) * 1),
    direct UInt64 DEFAULT arrayMap(other -> arrayMap($f, [other])[1], [id])[1],
    nested UInt64 DEFAULT arrayMap(other -> arrayMap($g, [other])[1], [id])[1],
    v_alias UInt64 DEFAULT ((id + 2 AS v) * 1),
    w_alias UInt64 DEFAULT ((id + 3 AS w) * 1),
    other UInt64 DEFAULT 1,
    PROJECTION p (SELECT id, direct ORDER BY id),
    PROJECTION q (SELECT id, nested ORDER BY id)
)
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_06581 (id) VALUES (1);
SELECT x, direct, nested FROM t_06581;

ALTER TABLE t_06581 MODIFY COLUMN other UInt64 DEFAULT 2;
ALTER TABLE t_06581 MODIFY COLUMN v_alias UInt64 DEFAULT ((id + 4 AS v) * 1);
ALTER TABLE t_06581 MODIFY COLUMN w_alias UInt64 DEFAULT ((id + 5 AS w) * 1);
ALTER TABLE t_06581 MODIFY COLUMN x UInt64 DEFAULT ((id + 2 AS shared) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- Each of the functions is enough to find the alias.
ALTER TABLE t_06581 DROP PROJECTION p;
ALTER TABLE t_06581 MODIFY COLUMN x UInt64 DEFAULT ((id + 2 AS shared) * 1); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_06581 DROP PROJECTION q;
ALTER TABLE t_06581 MODIFY COLUMN x UInt64 DEFAULT ((id + 2 AS shared) * 1);

SELECT name, default_expression FROM system.columns
WHERE database = currentDatabase() AND table = 't_06581' AND name IN ('x', 'other', 'v_alias', 'w_alias') ORDER BY name;

DROP TABLE t_06581;
DROP FUNCTION $g;
DROP FUNCTION $f;
"
