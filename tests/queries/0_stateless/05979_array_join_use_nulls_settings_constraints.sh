#!/usr/bin/env bash

# The schema-mismatch guard of views must see `array_join_use_nulls` as the query is executed with it,
# that is, after the `SETTINGS` clauses of the view query are clamped by the constraints of the settings profile.
# Here a `CONST` constraint keeps the setting disabled, so the views are read and filled without an error.
# Settings profiles are global, so the name of the profile is unique per test database.
# The `INSERT` is synchronous: an asynchronous insert is flushed in a context without the profile of the session.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PROFILE="aj_constraint_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -n -q "
DROP SETTINGS PROFILE IF EXISTS ${PROFILE};

CREATE VIEW v_aj_constraint (x UInt8) SQL SECURITY INVOKER AS
SELECT x
FROM (SELECT CAST([1], 'Array(Nullable(UInt8))') AS arr)
LEFT ARRAY JOIN arr AS x
SETTINGS array_join_use_nulls = 1;

CREATE TABLE src_aj_constraint (id UInt32, arr Array(UInt32)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dst_aj_constraint (id UInt32, x UInt32) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv_aj_constraint TO dst_aj_constraint AS
SELECT id, x FROM src_aj_constraint LEFT ARRAY JOIN arr AS x SETTINGS array_join_use_nulls = 1;

CREATE SETTINGS PROFILE ${PROFILE} SETTINGS array_join_use_nulls = 0 CONST;
SET profile = '${PROFILE}';

SELECT x, toTypeName(x) FROM v_aj_constraint;

INSERT INTO src_aj_constraint SETTINGS async_insert = 0 VALUES (1, [1, 2]), (2, []);
SELECT * FROM dst_aj_constraint ORDER BY ALL;

DROP VIEW v_aj_constraint;
DROP VIEW mv_aj_constraint;
DROP TABLE src_aj_constraint;
DROP TABLE dst_aj_constraint;
DROP SETTINGS PROFILE ${PROFILE};
"
