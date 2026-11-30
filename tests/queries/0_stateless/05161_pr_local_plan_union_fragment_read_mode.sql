-- Tags: no-parallel, no-fasttest
-- A fail point armed here fires for every query on the server, so this test must run alone.

-- Disable force_primary_key_reverse_order: the test checks `Read type: InOrder`, which becomes `InReverseOrder` with a reversed sorting key
SET force_primary_key_reverse_order = 0;

-- A fragment can hold more than one coordinated read: `parallel_replicas_allow_view_over_mergetree`
-- ships the outer query of a view, and a view that expands to `UNION ALL` puts every branch's read in
-- the one fragment, each answering to the coordinator. A condition from outside the fragment reaches
-- every branch where it is spliced into the replicas' query too; where it is not, it stays above the
-- fragment, and each branch orders its read only by what it fixes itself.

DROP TABLE IF EXISTS t_pr_union_mode_a;
DROP TABLE IF EXISTS t_pr_union_mode_b;
DROP VIEW IF EXISTS v_pr_union_mode;
DROP VIEW IF EXISTS v_pr_union_mode_ordered;

CREATE TABLE t_pr_union_mode_a (tenant UInt64, ts UInt64) ENGINE = MergeTree ORDER BY (tenant, ts)
    SETTINGS index_granularity = 128;
CREATE TABLE t_pr_union_mode_b (tenant UInt64, ts UInt64) ENGINE = MergeTree ORDER BY (tenant, ts)
    SETTINGS index_granularity = 128;
INSERT INTO t_pr_union_mode_a SELECT number % 100, number FROM numbers(10000);
INSERT INTO t_pr_union_mode_b SELECT number % 100, number + 100000 FROM numbers(10000);

-- The first branch fixes `tenant` with a filter of its own; the second fixes nothing. Both branches
-- travel to the replicas, so the first branch's ordering is one the replicas derive as well.
CREATE VIEW v_pr_union_mode AS
    SELECT tenant, ts FROM t_pr_union_mode_a WHERE tenant = 5
    UNION ALL
    SELECT tenant, ts FROM t_pr_union_mode_b;
-- The sort has to be inside the fragment for either branch to read in order.
CREATE VIEW v_pr_union_mode_ordered AS SELECT tenant, ts FROM v_pr_union_mode ORDER BY ts;

-- For runs with the old analyzer
SET enable_parallel_replicas = 1;
SET automatic_parallel_replicas_mode = 0;
SET max_parallel_replicas = 3;
SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET parallel_replicas_for_non_replicated_merge_tree = 1;
SET parallel_replicas_local_plan = 1;
SET parallel_replicas_min_number_of_rows_per_replica = 0;
SET parallel_replicas_plan_based = 0;
-- What puts both branches' reads in one fragment.
SET parallel_replicas_allow_view_over_mergetree = 1;
SET query_plan_optimize_prewhere = 1;
SET optimize_move_to_prewhere = 1;
SET optimize_read_in_order = 1;

-- Pin what decides whether the condition reaches the replicas at all: the splice writes it into the
-- query they are sent, so it never happens without
-- `allow_push_predicate_ast_for_distributed_subqueries`, and what it writes is not what they execute
-- when they were given a serialized plan instead - the distributed-plan CI jobs set that in users.d.
SET allow_push_predicate_ast_for_distributed_subqueries = 1;
SET serialize_query_plan = 0;
-- CI may inject 0, which keeps the condition above the initiator's read: the plans differ, the answer does not.
SET parallel_replicas_filter_pushdown = 1;

-- Without this the remote replicas may get no marks at all, and then they never send a read request
-- for the coordinator to check the mode of.
SYSTEM ENABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

SELECT 'the condition reaches the replicas, so both branches read in order';
-- The shipped query is a single-table `SELECT ... FROM v_pr_union_mode`, which the rewrite accepts: it
-- travels with `HAVING tenant = 5`, the replicas push it into both branches as the initiator does, and
-- both sides fix `tenant` in both reads.
SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS step
FROM (EXPLAIN description = 0, actions = 1 SELECT * FROM v_pr_union_mode_ordered WHERE tenant = 5 LIMIT 5)
WHERE explain LIKE '%Read type%';

SELECT 'and answers correctly';
SELECT count() FROM v_pr_union_mode_ordered WHERE tenant = 5;
SELECT * FROM v_pr_union_mode_ordered WHERE tenant = 5 ORDER BY ts LIMIT 5;

SELECT 'where it does not reach them, only the branch with its own filter reads in order';
-- With the rewrite turned off the replicas run the fragment as it was written, so `tenant = 5` stays
-- above it: `InOrder` for the branch that fixes `tenant` itself, `Default` for the branch that does not.
SET allow_push_predicate_ast_for_distributed_subqueries = 0;

SELECT replaceRegexpOne(explain, '^[^A-Za-z]*', '') AS step
FROM (EXPLAIN description = 0, actions = 1 SELECT * FROM v_pr_union_mode_ordered WHERE tenant = 5 LIMIT 5)
WHERE explain LIKE '%Read type%';

SELECT 'and answers correctly';
SELECT count() FROM v_pr_union_mode_ordered WHERE tenant = 5;
SELECT * FROM v_pr_union_mode_ordered WHERE tenant = 5 ORDER BY ts LIMIT 5;

SET allow_push_predicate_ast_for_distributed_subqueries = 1;

SELECT 'a condition that prunes every branch away still answers';
-- One branch of this fragment reads in order, and a coordinator serving an in-order stream used to
-- report that stream as still holding ranges even when the announcement carried none. With the
-- condition pruning both branches to nothing, no replica is ever given work, and releasing the
-- replicas that got none then tripped over its own check that someone must have been used
-- (`!replicas_used.empty()`, a debug build only).
SELECT * FROM v_pr_union_mode_ordered WHERE tenant = 65535 ORDER BY ts LIMIT 5;
SELECT count() FROM v_pr_union_mode_ordered WHERE tenant = 65535;

SYSTEM DISABLE FAILPOINT parallel_replicas_wait_for_unused_replicas;

DROP VIEW v_pr_union_mode_ordered;
DROP VIEW v_pr_union_mode;
DROP TABLE t_pr_union_mode_b;
DROP TABLE t_pr_union_mode_a;
