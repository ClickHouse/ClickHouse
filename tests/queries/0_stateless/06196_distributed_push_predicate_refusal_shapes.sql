-- A filter above a `Distributed` read is spliced into the query the shards run, as a `HAVING`, by the
-- AST rewrite `PredicateRewriteVisitorData::rewriteSubquery`. The rewrite refuses a fragment as a whole
-- when a clause of it would see a different set of rows once the condition is inside, and then the
-- condition is only applied to what the shards return. One query per kind of refusal, plus one shape
-- that is taken, each checked two ways: the answer, and whether the query the shard received carries a
-- `HAVING` (`system.query_log`, the secondary row, correlated by `log_comment`).
--
--   * `FINAL`: refused while `enable_optimize_predicate_expression_to_final_subquery = 0`. Documented in
--     docs/reference/settings/session-settings/enable-optimize-predicate-expression.mdx: "If disabled,
--     the filter is not added to such queries and is applied only after receiving data from the remote
--     servers." The answer must not change either way, so a value that only the replaced row carries is
--     asked for as well: a condition that reached the shard ahead of the `FINAL` de-duplication would
--     resurrect that row.
--   * `WITH FILL`, `LIMIT AFTER`, `LIMIT UNTIL` (docs/reference/statements/select/order-by.mdx) and
--     `ORDER BY` together with `OFFSET` (docs/reference/statements/select/offset.mdx): each picks its
--     rows from the stream the shard produces, so a condition inside the shard query would change which
--     rows it picks. `ORDER BY a OFFSET 2` shows this in the answer on its own: the condition drops one
--     row, so a shard that filtered first would skip two of the remaining 19 and return 17, not 18.
--
-- The sibling test 05183_pr_local_plan_rewrite_refusal_shapes covers the refusals of the parallel
-- replicas local plan, where `FINAL` is never run and these clauses are not exercised.

-- The stress profile sets `ast_fuzzer_runs = 5`; a fuzzed re-run inherits `log_comment` and would win
-- the lookup against `system.query_log` below.
SET ast_fuzzer_runs = 0;

DROP TABLE IF EXISTS t_push_refusal;
DROP TABLE IF EXISTS r_push_refusal;
DROP TABLE IF EXISTS d_push_refusal;
DROP TABLE IF EXISTS dr_push_refusal;

CREATE TABLE t_push_refusal (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_push_refusal SELECT number, number * 10 FROM numbers(20);

-- A version column, so which of the two rows per key `FINAL` keeps does not depend on the merges:
-- `b = a * 10` is replaced by `b = a * 10 + 5`.
CREATE TABLE r_push_refusal (a UInt64, b UInt64, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY a;
INSERT INTO r_push_refusal SELECT number, number * 10, 1 FROM numbers(20);
INSERT INTO r_push_refusal SELECT number, number * 10 + 5, 2 FROM numbers(20);

CREATE TABLE d_push_refusal AS t_push_refusal
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), 't_push_refusal');
CREATE TABLE dr_push_refusal AS r_push_refusal
    ENGINE = Distributed(test_shard_localhost, currentDatabase(), 'r_push_refusal');

-- These decide whether the AST rewrite runs at all, and that the shards are asked over the network, so
-- that the query they receive is a row of `system.query_log` of its own.
SET allow_push_predicate_ast_for_distributed_subqueries = 1;
SET serialize_query_plan = 0;
SET prefer_localhost_replica = 0;
SET enable_parallel_replicas = 0;
SET distributed_push_down_limit = 1;
SET log_queries = 1;

-- The lookups below are bounded by the time this attempt started, so rows an earlier run left behind
-- cannot satisfy them when that run shared this database (`clickhouse-test --database`).
CREATE TEMPORARY TABLE start_ts_push_refusal AS (SELECT now() AS ts);

SELECT 'answers';

SELECT 'taken', count() FROM (SELECT a, b FROM d_push_refusal) WHERE a = 3
SETTINGS enable_optimize_predicate_expression_to_final_subquery = 0, log_comment = '06196_1_taken';

SELECT 'final_replaced', count() FROM (SELECT a, b FROM dr_push_refusal FINAL) WHERE b = 30
SETTINGS enable_optimize_predicate_expression_to_final_subquery = 0, log_comment = '06196_2_final_replaced';

SELECT 'final_kept', count() FROM (SELECT a, b FROM dr_push_refusal FINAL) WHERE b = 35
SETTINGS enable_optimize_predicate_expression_to_final_subquery = 0, log_comment = '06196_3_final_kept';

SELECT 'with_fill', count() FROM (SELECT a, b FROM d_push_refusal ORDER BY a WITH FILL STEP 1) WHERE a = 3
SETTINGS log_comment = '06196_4_with_fill';

SELECT 'limit_after', count() FROM (SELECT a, b FROM d_push_refusal ORDER BY a LIMIT AFTER a >= 2) WHERE a != 0
SETTINGS log_comment = '06196_5_limit_after';

SELECT 'limit_until', count() FROM (SELECT a, b FROM d_push_refusal ORDER BY a LIMIT UNTIL a >= 6) WHERE a != 0
SETTINGS log_comment = '06196_6_limit_until';

SELECT 'order_by_offset', count() FROM (SELECT a, b FROM d_push_refusal ORDER BY a OFFSET 2) WHERE a != 0
SETTINGS log_comment = '06196_7_order_by_offset';

SYSTEM FLUSH LOGS query_log;

SELECT 'condition in the shard query';

-- `max` over the secondary rows of one shape: one shard query is expected, and a connection retry would
-- repeat the same text rather than add a different answer. The shard's row carries the cluster's default
-- database and not the initiator's, so the copies of this test that run beside each other are told apart
-- by the database inside the shipped text; `clickhouse-test` makes those names all of one length, so no
-- one of them is a part of another.
-- Only the comments of the form this test sets, `06196_<number>_<shape>`, are taken. In a `Replicated`
-- database each `CREATE TABLE` above is also executed from the DDL log as a non-initial query, with the
-- comment `clickhouse-test` passes, which starts with `06196_` as well.
SELECT
    replaceRegexpOne(log_comment, '^06196_\\d+_', '') AS shape,
    max(countSubstrings(query, 'HAVING') > 0) AS condition_in_shard_query
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= (SELECT ts FROM start_ts_push_refusal)
  AND NOT is_initial_query AND type = 'QueryFinish'
  AND match(log_comment, '^06196_\\d+_') AND position(query, currentDatabase()) > 0
GROUP BY log_comment, shape
ORDER BY log_comment;

DROP TABLE dr_push_refusal;
DROP TABLE d_push_refusal;
DROP TABLE r_push_refusal;
DROP TABLE t_push_refusal;
