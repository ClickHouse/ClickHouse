-- A `Merge` table reads every child with its own plan, and read-in-order has to combine each
-- of them with the expressions that stayed above the `Merge` read. An empty `MergeTree` child
-- contributes no plan at all, a non-empty one contributes the column-conversion chain that
-- `ReadFromMerge` puts on top of it, so one `Merge` table over an empty and a non-empty child
-- exercises both ways of building that combined expression DAG.
-- The filter is kept above the `Merge` read (`query_plan_filter_push_down = 0`), so the outer
-- `WHERE a = 1` is the only thing that fixes a column, and the sorting-key suffix `b` can be
-- used as a sorted prefix only if that fixed column is carried into both combined DAGs.
-- Expected behaviour: `optimize_read_in_order` changes the plan, never the answer (see its
-- description in docs/en/operations/settings/settings.md), and a `Merge` table returns the rows
-- of its children (docs/en/engines/table-engines/special/merge.md).

DROP TABLE IF EXISTS t_combined_dag_data;
DROP TABLE IF EXISTS t_combined_dag_empty;
DROP TABLE IF EXISTS t_combined_dag_merge;

CREATE TABLE t_combined_dag_data (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b);
-- Never inserted into: a child without parts gives the `Merge` read an uninitialized child plan.
CREATE TABLE t_combined_dag_empty (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b);

INSERT INTO t_combined_dag_data SELECT 1, number FROM numbers(10);

CREATE TABLE t_combined_dag_merge (a UInt64, b UInt64)
    ENGINE = Merge(currentDatabase(), '^t_combined_dag_(data|empty)$');

-- Keep the filter above the `Merge` read and keep the plan single-node: that is what makes the
-- outer filter, rather than a child prewhere, the source of the fixed column `a`.
SET query_plan_filter_push_down = 0, query_plan_merge_filters = 0, optimize_move_to_prewhere = 0,
    read_in_order_use_virtual_row = 0, enable_parallel_replicas = 0;

-- The smallest and the largest `b` of the rows with `a = 1`, with and without the optimization:
-- 0, 1, 2 and 9, 8 either way.
SELECT b FROM t_combined_dag_merge WHERE a = 1 ORDER BY b LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT b FROM t_combined_dag_merge WHERE a = 1 ORDER BY b LIMIT 3 SETTINGS optimize_read_in_order = 0;
SELECT b FROM t_combined_dag_merge WHERE a = 1 ORDER BY b DESC LIMIT 2 SETTINGS optimize_read_in_order = 1;
SELECT b FROM t_combined_dag_merge WHERE a = 1 ORDER BY b DESC LIMIT 2 SETTINGS optimize_read_in_order = 0;

-- All ten rows of the non-empty child match the filter, the empty child adds none.
SELECT count() FROM t_combined_dag_merge WHERE a = 1 SETTINGS optimize_read_in_order = 1;

-- The optimization is really taken: `b` is a sorted prefix of the `Merge` read only because the
-- fixed column `a` reached the combined DAG of both children. One matching plan line with the
-- optimization, none without it.
SELECT count() FROM (
    EXPLAIN actions = 1 SELECT b FROM t_combined_dag_merge WHERE a = 1 ORDER BY b LIMIT 3
    SETTINGS optimize_read_in_order = 1, explain_query_plan_default = 'pretty'
) WHERE explain LIKE '%Prefix sort description: b ASC%';
SELECT count() FROM (
    EXPLAIN actions = 1 SELECT b FROM t_combined_dag_merge WHERE a = 1 ORDER BY b LIMIT 3
    SETTINGS optimize_read_in_order = 0, explain_query_plan_default = 'pretty'
) WHERE explain LIKE '%Prefix sort description: b ASC%';

DROP TABLE t_combined_dag_merge;
DROP TABLE t_combined_dag_empty;
DROP TABLE t_combined_dag_data;
