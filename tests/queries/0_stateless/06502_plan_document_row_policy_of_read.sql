-- `RUN PLAN` adds the row policy of the table to each `read` node, so the export must refuse a plan whose read has
-- another policy or has its policy in a step above the read.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_remove_unused_columns = 1;

DROP TABLE IF EXISTS rows_mt;
DROP TABLE IF EXISTS rows_log;
DROP TABLE IF EXISTS rows_free;

CREATE TABLE rows_mt (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE rows_log (n UInt64) ENGINE = StripeLog;
CREATE TABLE rows_free (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO rows_mt SELECT number FROM numbers(10);
INSERT INTO rows_log SELECT number FROM numbers(10);
INSERT INTO rows_free SELECT number FROM numbers(10);

CREATE ROW POLICY policy_06502 ON rows_mt FOR SELECT USING n >= 7 TO ALL;
CREATE ROW POLICY policy_06502 ON rows_log FOR SELECT USING rowNumberInBlock() % 2 = 0 TO ALL;

SELECT 'The read has the policy that `RUN PLAN` adds';
EXPLAIN plan_document = 1 SELECT n FROM rows_mt WHERE n != 8;
RUN PLAN $plan${"version": 1, "result": "sort_2", "nodes": [
    {"id": "read_1", "op": "read", "table": "rows_mt", "columns": ["n"], "filter": "n != 8"},
    {"id": "sort_2", "op": "sort", "input": "read_1", "by": ["n"]}]}$plan$;

SELECT 'The storage cannot filter, so the policy is above the read';
SELECT count() FROM (SELECT n FROM rows_log);
EXPLAIN plan_document = 1 SELECT n FROM rows_log; -- { serverError NOT_IMPLEMENTED }

SELECT 'The view reads without the policies of the current user';
CREATE VIEW view_none SQL SECURITY NONE AS SELECT n FROM rows_mt;
SELECT count() FROM (SELECT n FROM view_none);
EXPLAIN plan_document = 1 SELECT n FROM view_none; -- { serverError NOT_IMPLEMENTED }

SELECT 'The materialized view has a policy, and its table has none';
CREATE TABLE source (n UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv TO rows_free AS SELECT n FROM source;
EXPLAIN plan_document = 1 SELECT n FROM mv;
CREATE ROW POLICY policy_06502 ON mv FOR SELECT USING n < 3 TO ALL;
SELECT count() FROM (SELECT n FROM mv);
EXPLAIN plan_document = 1 SELECT n FROM mv; -- { serverError NOT_IMPLEMENTED }

SELECT 'The materialized view and its table have different policies';
CREATE ROW POLICY policy_06502 ON rows_free FOR SELECT USING n > 0 TO ALL;
SELECT count() FROM (SELECT n FROM mv);
EXPLAIN plan_document = 1 SELECT n FROM mv; -- { serverError NOT_IMPLEMENTED }

DROP ROW POLICY policy_06502 ON rows_mt;
DROP ROW POLICY policy_06502 ON rows_log;
DROP ROW POLICY policy_06502 ON rows_free;
DROP ROW POLICY policy_06502 ON mv;
DROP VIEW mv;
DROP VIEW view_none;
DROP TABLE source;
DROP TABLE rows_free;
DROP TABLE rows_log;
DROP TABLE rows_mt;
