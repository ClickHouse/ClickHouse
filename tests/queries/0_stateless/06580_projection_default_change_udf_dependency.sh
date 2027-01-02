#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a SQL UDF is created on one server only, and the other replicas of the database could not run the DDL that uses it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A change of the default of a column that a projection computes from through a SQL UDF is rejected, also when the UDF is
# passed by its bare name to a higher-order function, so the expression does not name the column that the UDF body reads.

# The names of SQL UDFs are global: make them different in parallel runs of the test.
f="f_06580_${CLICKHOUSE_DATABASE}"
g="g_06580_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS t_06580_udf_dependency;
DROP FUNCTION IF EXISTS $f;
DROP FUNCTION IF EXISTS $g;

CREATE FUNCTION $f AS v -> v + x;
CREATE FUNCTION $g AS v -> $f(v);

CREATE TABLE t_06580_udf_dependency (id UInt64, z UInt64)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_06580_udf_dependency VALUES (1, 0);

ALTER TABLE t_06580_udf_dependency ADD COLUMN x UInt64 DEFAULT 1;
ALTER TABLE t_06580_udf_dependency ADD COLUMN y UInt64 DEFAULT arrayMap($f, [id])[1];
ALTER TABLE t_06580_udf_dependency ADD COLUMN w UInt64 DEFAULT arrayMap($g, [id])[1];
ALTER TABLE t_06580_udf_dependency ADD COLUMN u UInt64 DEFAULT 5;
ALTER TABLE t_06580_udf_dependency ADD PROJECTION p (SELECT y, w, count() GROUP BY y, w);
ALTER TABLE t_06580_udf_dependency UPDATE z = x WHERE 1, MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

ALTER TABLE t_06580_udf_dependency MODIFY COLUMN x UInt64 DEFAULT 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- An unrelated default can still change.
ALTER TABLE t_06580_udf_dependency MODIFY COLUMN u UInt64 DEFAULT 6;

SELECT y, w, count() FROM t_06580_udf_dependency GROUP BY y, w ORDER BY y
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT x, y, w, u, count() FROM t_06580_udf_dependency GROUP BY x, y, w, u ORDER BY x
SETTINGS optimize_use_projections = 0;

DROP TABLE t_06580_udf_dependency;
DROP FUNCTION $g;
DROP FUNCTION $f;
"
