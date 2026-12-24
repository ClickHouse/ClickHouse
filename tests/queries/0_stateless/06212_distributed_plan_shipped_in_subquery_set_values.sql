-- A distributed plan does not ship the plan of an `IN` subquery to its worker tasks: every subquery
-- set ships as its built values, bounded by `max_rows_to_transfer` / `max_bytes_to_transfer`, and a
-- set without complete values is an error, because shipping the subquery plan instead would make
-- every task re-run the subquery (`QueryPlan::serializeForDistributedTask`, QueryPlan.h:155-158,
-- implemented in SetsSerialization.cpp:136-158). This test pins the three outcomes of that contract:
-- a complete set keeps the `IN` result, an incomplete set is refused, an over-limit set is refused.

SET enable_parallel_replicas = 0;
-- The randomizer sets `automatic_parallel_replicas_mode = 2`, which decides the read strategy by
-- statistics; pin it so the plan below is always the distributed one.
SET automatic_parallel_replicas_mode = 0;
-- A distributed aggregation cannot enforce a global `max_rows_to_group_by`, so a nonzero value
-- makes every query here fall back to local execution, where no set is shipped.
SET max_rows_to_group_by = 0;
-- `rewrite_in_to_join` would replace the set with a join, so there would be no set to ship.
SET rewrite_in_to_join = 0;
SET make_distributed_plan = 1, distributed_plan_execute_locally = 1;

DROP TABLE IF EXISTS t_ship_set;
DROP VIEW IF EXISTS v_ship_set_without_values;

CREATE TABLE t_ship_set (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_ship_set SELECT number FROM numbers(100);

-- A complete set ships as its values, so `IN` keeps the result it has without a distributed plan.
SELECT count() FROM t_ship_set WHERE k IN (SELECT number FROM numbers(10));

-- An empty set ships as zero values of its single key column, and matches nothing.
SELECT count() FROM t_ship_set WHERE k IN (SELECT number FROM numbers(0));

-- `set_overflow_mode = 'break'` stops the build at `max_rows_in_set`, so the set no longer holds
-- every row of the subquery. Shipping it would make `IN` on the workers return fewer rows than the
-- same query without a distributed plan, so the truncated set is refused instead.
SELECT count() FROM t_ship_set WHERE k IN (SELECT number FROM numbers(10))
SETTINGS max_rows_in_set = 1, set_overflow_mode = 'break'; -- { serverError SUPPORT_IS_DISABLED }

-- A set can also be built without keeping its values: `use_index_for_in_with_subqueries_max_values`
-- drops them once the set is larger than the limit, because above that size they are no longer used
-- for index analysis. The setting is read in the scope that builds the set, so the view's own
-- `SETTINGS` apply to it, while the outer query is the one that ships it. Such a set has no values
-- to ship and is refused too, rather than shipped as an empty or partial set.
CREATE VIEW v_ship_set_without_values AS
    SELECT count() AS c FROM t_ship_set WHERE k IN (SELECT number FROM numbers(10))
    SETTINGS make_distributed_plan = 0, use_index_for_in_with_subqueries_max_values = 1;
SELECT c FROM v_ship_set_without_values; -- { serverError SUPPORT_IS_DISABLED }

-- The shipped values are bounded by the transfer limits. A set over the limit always throws,
-- whatever the overflow mode: returning a partial set would change `IN` on the workers.
SELECT count() FROM t_ship_set WHERE k IN (SELECT number FROM numbers(10))
SETTINGS max_bytes_to_transfer = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- The same set within the transfer limits ships and keeps the `IN` result.
SELECT count() FROM t_ship_set WHERE k IN (SELECT number FROM numbers(10))
SETTINGS max_rows_to_transfer = 10, max_bytes_to_transfer = 1000;

DROP VIEW v_ship_set_without_values;
DROP TABLE t_ship_set;
