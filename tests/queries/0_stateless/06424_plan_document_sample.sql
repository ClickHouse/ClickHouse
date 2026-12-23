-- A `read` node of a plan document with `sample` reads a part of the rows as `FROM table SAMPLE` does, and
-- `sample_offset` is the `OFFSET` of that clause.

DROP TABLE IF EXISTS t_sample_visits;
DROP TABLE IF EXISTS t_sample_latest;
DROP TABLE IF EXISTS t_sample_no_key;

CREATE TABLE t_sample_visits (user UInt32, amount UInt64) ENGINE = MergeTree ORDER BY (intHash32(user), user) SAMPLE BY intHash32(user);
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_sample_visits;
INSERT INTO t_sample_visits SELECT number, number % 100 FROM numbers(10000);

-- Each user has two rows in two parts, and `FINAL` returns the second one.
CREATE TABLE t_sample_latest (user UInt32, amount UInt64) ENGINE = ReplacingMergeTree ORDER BY (intHash32(user), user)
SAMPLE BY intHash32(user);
SYSTEM STOP MERGES t_sample_latest;
INSERT INTO t_sample_latest SELECT number, number % 100 FROM numbers(2000);
INSERT INTO t_sample_latest SELECT number, 1000 + number % 100 FROM numbers(2000);

CREATE TABLE t_sample_no_key (user UInt32) ENGINE = MergeTree ORDER BY user;

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- a ratio, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "sample": "1/10"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"]}]}$plan$;
SELECT count(), sum(user), sum(amount) FROM t_sample_visits SAMPLE 1/10;

SELECT '-- a ratio as a decimal number and an offset, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "sample": "0.1", "sample_offset": "1/2"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"]}]}$plan$;
SELECT count(), sum(user), sum(amount) FROM t_sample_visits SAMPLE 0.1 OFFSET 1/2;

SELECT '-- a ratio with a filter and FINAL, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_latest", "columns": ["user", "amount"], "filter": "amount < 1050", "final": true,
   "sample": "1/4"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"]}]}$plan$;
SELECT count(), sum(user), sum(amount) FROM t_sample_latest FINAL SAMPLE 1/4 WHERE amount < 1050;

SELECT '-- the column _sample_factor, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["amount", "_sample_factor"], "sample": "1/10"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["sum(amount * _sample_factor) AS total"]}]}$plan$;
SELECT sum(amount * _sample_factor) FROM t_sample_visits SAMPLE 1/10;

SELECT '-- the documents of queries: a ratio, a ratio with an offset';
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
EXPLAIN plan_document = 1 SELECT count(), sum(amount) FROM t_sample_visits SAMPLE 1/10 WHERE amount < 50;
EXPLAIN plan_document = 1 SELECT count(), sum(amount) FROM t_sample_visits SAMPLE 0.1 OFFSET 1/2;

SELECT '-- the document of a document';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "sample": "0.1", "sample_offset": "1/2"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(amount) AS total"]}]}$plan$;

SELECT '-- an offset without a ratio';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user"], "sample_offset": "1/2"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a ratio that is not a number';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user"], "sample": "half"}]}$plan$; -- { serverError SYNTAX_ERROR }

SELECT '-- a ratio with more text after it';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user"], "sample": "1/10 WHERE user > 5"}]}$plan$; -- { serverError SYNTAX_ERROR }

SELECT '-- a table without a sampling key';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_no_key", "columns": ["user"], "sample": "1/10"}]}$plan$; -- { serverError SAMPLING_NOT_SUPPORTED }

SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

SELECT '-- a cluster: every node reads a part of the sampled rows';
RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "mode": "parallel", "sample": "1/10"},
  {"id": "pa", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"],
   "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"],
   "phase": "final"}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "mode": "parallel", "sample": "1/10"},
  {"id": "pa", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"],
   "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "input": "g", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"],
   "phase": "final"}]}$plan$;

DROP TABLE t_sample_visits;
DROP TABLE t_sample_latest;
DROP TABLE t_sample_no_key;
