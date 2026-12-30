#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: CREATE FUNCTION creates the function only on the server that ran it, the other replicas cannot replay a table that names it.

# A SQL function that is passed by name is not a part of the text of a projection query, and its body can name any column of the table.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

F="${CLICKHOUSE_DATABASE}_f"

$CLICKHOUSE_CLIENT -q "
CREATE FUNCTION ${F}_first AS (x, y) -> x;
CREATE FUNCTION ${F}_matcher AS x -> ${F}_first(*);
CREATE FUNCTION ${F}_column AS x -> ${F}_first(x, b);

-- the projections are calculated on INSERT
CREATE TABLE t
(
    a UInt8,
    b UInt8,
    PROJECTION p_matcher (SELECT sum(arraySum(arrayMap(${F}_matcher, [a])))),
    PROJECTION p_column (SELECT sum(arraySum(arrayMap(${F}_column, [a])))),
    PROJECTION p_where_matcher (SELECT a WHERE arraySum(arrayMap(${F}_matcher, [a])) > 1 ORDER BY a),
    PROJECTION p_where_column (SELECT a WHERE arraySum(arrayMap(${F}_column, [a])) > 1 ORDER BY a)
)
ENGINE = MergeTree ORDER BY a;
INSERT INTO t VALUES (1, 2), (3, 4);
SELECT a FROM mergeTreeProjection(currentDatabase(), 't', 'p_where_matcher');
SELECT a FROM mergeTreeProjection(currentDatabase(), 't', 'p_where_column');

-- the part does not have the projection, each aggregation analyzes it
CREATE TABLE t_matcher (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_matcher VALUES (1, 2), (3, 4);
ALTER TABLE t_matcher ADD PROJECTION p (SELECT sum(arraySum(arrayMap(${F}_matcher, [a]))));
SELECT sum(a) FROM t_matcher SETTINGS optimize_use_projections = 1;

CREATE TABLE t_column (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_column VALUES (1, 2), (3, 4);
ALTER TABLE t_column ADD PROJECTION p (SELECT sum(arraySum(arrayMap(${F}_column, [a]))));
SELECT sum(a) FROM t_column SETTINGS optimize_use_projections = 1;

CREATE TABLE t_alias (a UInt8, b UInt8, al ALIAS arraySum(arrayMap(${F}_column, [a]))) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias VALUES (1, 2), (3, 4);
ALTER TABLE t_alias ADD PROJECTION p (SELECT sum(al));
SELECT sum(a) FROM t_alias SETTINGS optimize_use_projections = 1;

DROP TABLE t;
DROP TABLE t_matcher;
DROP TABLE t_column;
DROP TABLE t_alias;
DROP FUNCTION ${F}_column;
DROP FUNCTION ${F}_matcher;
DROP FUNCTION ${F}_first;
"
