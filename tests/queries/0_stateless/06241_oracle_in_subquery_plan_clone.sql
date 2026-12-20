-- Tags: no-parallel
-- Tag no-parallel: the test compares a delta of the system-global `system.errors` counter.

-- The read step of an `Oracle` table is cloned when an `IN` subquery over that table is built for
-- primary key analysis: `FutureSetFromSubquery::buildOrderedSetInplace` copies the plan of the
-- subquery (`src/Interpreters/PreparedSets.cpp`) so that the build is speculative and leaves the
-- original plan intact. A plan that holds a step without a `clone()` cannot be copied:
-- `QueryPlan::clone` lets `IQueryPlanStep::clone` throw `NOT_IMPLEMENTED` ("Cannot clone ... plan
-- step", `src/Processors/QueryPlan/IQueryPlanStep.cpp`), the build catches that refusal and takes the
-- old destructive path. The refusal is invisible to the client but it is counted in `system.errors`,
-- so the delta of that counter tells the two paths apart; the test 04489 asserts the same way.
-- Nothing listens on the port 1, so the subquery fails at connecting, which is after the plan was
-- cloned. The query must report that failure, and not that a not-ready set reached the `IN` function.

SET enable_oracle = 1;
-- The setting that makes primary key analysis build the set in place, and so clone the plan.
SET use_index_for_in_with_subqueries = 1;
-- A distributed plan converts the source of the set instead of reading it here, and automatic parallel
-- replicas rewrite the read of the local table; both change which plan the analysis sees.
SET make_distributed_plan = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS oracle_clone_source;
DROP TABLE IF EXISTS oracle_clone_probe;
DROP TABLE IF EXISTS oracle_clone_errors;

CREATE TABLE oracle_clone_source (ID Int64)
ENGINE = Oracle('127.0.0.1:1', 'service', 'employees', 'user', 'password')
SETTINGS connect_timeout = 1, fetch_size = 100;

-- The probe needs a primary key and a part, otherwise the analysis of the key never prepares the set.
CREATE TABLE oracle_clone_probe (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO oracle_clone_probe VALUES (1), (2), (3);

CREATE TABLE oracle_clone_errors (value UInt64) ENGINE = MergeTree ORDER BY value;

-- Primary key analysis clones the read of the Oracle table and runs the clone. The connection fails
-- and the query reports that failure.
-- The counter is server-global, so compare a delta taken around one query, never an absolute value.
INSERT INTO oracle_clone_errors SELECT sum(value) FROM system.errors WHERE name = 'NOT_IMPLEMENTED';
SELECT count() FROM oracle_clone_probe WHERE k IN (SELECT ID FROM oracle_clone_source); -- { serverError ALL_CONNECTION_TRIES_FAILED }
INSERT INTO oracle_clone_errors SELECT sum(value) FROM system.errors WHERE name = 'NOT_IMPLEMENTED';
-- 1: the plan of the subquery was copied, so no clone was refused while the set was built in place.
-- Without a `clone()` for the read step of the Oracle table the counter grows here instead.
SELECT max(value) = min(value) FROM oracle_clone_errors;

TRUNCATE TABLE oracle_clone_errors;

-- The same shape with a nested `IN`, whose subquery plan holds a `DelayedCreatingSetsStep`. That step
-- is deliberately not clonable, so this plan is refused and the counter does grow: the delta above is
-- a measurement and not a constant.
INSERT INTO oracle_clone_errors SELECT sum(value) FROM system.errors WHERE name = 'NOT_IMPLEMENTED';
SELECT count() FROM oracle_clone_probe
WHERE k IN (SELECT ID FROM oracle_clone_source WHERE ID IN (SELECT 2)); -- { serverError ALL_CONNECTION_TRIES_FAILED }
INSERT INTO oracle_clone_errors SELECT sum(value) FROM system.errors WHERE name = 'NOT_IMPLEMENTED';
SELECT max(value) > min(value) FROM oracle_clone_errors;

-- The same reason without primary key analysis, where the plan is not cloned and the set is built once.
SELECT count() FROM oracle_clone_probe WHERE k IN (SELECT ID FROM oracle_clone_source)
SETTINGS use_index_for_in_with_subqueries = 0; -- { serverError ALL_CONNECTION_TRIES_FAILED }

-- A clone is also made for a subquery that is read with the key, and that one is built and used.
SELECT count() FROM oracle_clone_probe WHERE k IN (SELECT 2);

-- The failed speculative builds changed nothing in the local table.
SELECT count() FROM oracle_clone_probe;

DROP TABLE oracle_clone_errors;
DROP TABLE oracle_clone_probe;
DROP TABLE oracle_clone_source;
