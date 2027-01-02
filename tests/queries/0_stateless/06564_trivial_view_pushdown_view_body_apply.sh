#!/usr/bin/env bash
# Tags: distributed
# The body of a view over a `Distributed` table may be executed by each shard on its own only when it computes every row
# from one source row. The text of the view query does not show an aggregate or a window function that is passed by name,
# as in `COLUMNS(x) APPLY sum`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

udf_aggregate="${CLICKHOUSE_DATABASE}_sum"
udf_window="${CLICKHOUSE_DATABASE}_sum_over"

$CLICKHOUSE_CLIENT -m -q "
DROP FUNCTION IF EXISTS $udf_aggregate;
DROP FUNCTION IF EXISTS $udf_window;
CREATE FUNCTION $udf_aggregate AS x -> sum(x);
CREATE FUNCTION $udf_window AS x -> sum(x) OVER ();

CREATE TABLE t_local (x UInt32, y String) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_local VALUES (10, 'a'), (20, 'b');
CREATE TABLE t_dist AS t_local ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), t_local);

CREATE VIEW v_regexp AS SELECT COLUMNS('^x\$') APPLY sum FROM t_dist;
CREATE VIEW v_list AS SELECT COLUMNS(x) APPLY sum FROM t_dist;
CREATE VIEW v_qualified_regexp AS SELECT t_dist.COLUMNS('^x\$') APPLY sum FROM t_dist;
CREATE VIEW v_qualified_list AS SELECT t_dist.COLUMNS(x) APPLY sum FROM t_dist;
CREATE VIEW v_parametric AS SELECT COLUMNS(x) APPLY quantileExact(0.5) FROM t_dist;
CREATE VIEW v_nested_columns AS SELECT plus(COLUMNS(x) APPLY sum, 1) FROM t_dist;
CREATE VIEW v_nested_asterisk AS SELECT plus(* EXCEPT (y) APPLY sum, 1) FROM t_dist;
CREATE VIEW v_udf_aggregate AS SELECT COLUMNS(x) APPLY $udf_aggregate FROM t_dist;
CREATE VIEW v_udf_window AS SELECT COLUMNS(x) APPLY $udf_window FROM t_dist;

SET optimize_trivial_view_pushdown_to_distributed = 1;

SELECT 'regexp', * FROM v_regexp;
SELECT 'list', * FROM v_list;
SELECT 'qualified regexp', * FROM v_qualified_regexp;
SELECT 'qualified list', * FROM v_qualified_list;
SELECT 'parametric', * FROM v_parametric;
SELECT 'nested COLUMNS', * FROM v_nested_columns;
SELECT 'nested asterisk', * FROM v_nested_asterisk;
SELECT 'UDF with an aggregate', * FROM v_udf_aggregate;
SELECT 'UDF with a window function', * FROM v_udf_window;

CREATE VIEW v_plain AS SELECT COLUMNS('^x\$') FROM t_dist;
CREATE VIEW v_apply_scalar AS SELECT COLUMNS(x) APPLY toString FROM t_dist;
CREATE VIEW v_except AS SELECT COLUMNS('.*') EXCEPT (y) FROM t_dist;

-- The step 'Convert VIEW subquery result to VIEW table structure' is in the plan only when the view is not pushed down.
SET explain_query_plan_default = 'legacy';
SELECT 'pushed down: plain', countIf(explain LIKE '%VIEW subquery%') = 0 FROM (EXPLAIN SELECT * FROM v_plain);
SELECT 'pushed down: APPLY toString', countIf(explain LIKE '%VIEW subquery%') = 0 FROM (EXPLAIN SELECT * FROM v_apply_scalar);
SELECT 'pushed down: EXCEPT', countIf(explain LIKE '%VIEW subquery%') = 0 FROM (EXPLAIN SELECT * FROM v_except);
SELECT 'pushed down: APPLY sum', countIf(explain LIKE '%VIEW subquery%') = 0 FROM (EXPLAIN SELECT * FROM v_list);

DROP TABLE v_regexp, v_list, v_qualified_regexp, v_qualified_list, v_parametric, v_nested_columns, v_nested_asterisk,
    v_udf_aggregate, v_udf_window, v_plain, v_apply_scalar, v_except, t_dist, t_local;
DROP FUNCTION $udf_aggregate;
DROP FUNCTION $udf_window;
"
