-- Tags: zookeeper, no-replicated-database, no-tsan, no-asan, no-msan

-- An INSERT ... SELECT into a replicated table whose SELECT carries a long chain of cross-referencing
-- WITH elements and is not eligible for distributed execution (here its FROM is a subquery) must run as
-- an ordinary local insert and succeed, not fail with TOO_BIG_AST from needlessly expanding the WITH
-- clause. parallel_distributed_insert_select is pinned so the distributed route is actually attempted,
-- and max_expanded_ast_elements is kept low so any stray WITH expansion would be caught.

SET parallel_distributed_insert_select = 2, enable_global_with_statement = 1, max_expanded_ast_elements = 10000;

DROP TABLE IF EXISTS t_with_expansion_dst;

CREATE TABLE t_with_expansion_dst (x UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_with_expansion_dst', 'r1') ORDER BY tuple();

INSERT INTO t_with_expansion_dst
WITH (SELECT 1) AS a1, (SELECT a1 + 1) AS a2, (SELECT a2 + 1) AS a3, (SELECT a3 + 1) AS a4, (SELECT a4 + 1) AS a5, (SELECT a5 + 1) AS a6, (SELECT a6 + 1) AS a7, (SELECT a7 + 1) AS a8, (SELECT a8 + 1) AS a9, (SELECT a9 + 1) AS a10, (SELECT a10 + 1) AS a11, (SELECT a11 + 1) AS a12, (SELECT a12 + 1) AS a13, (SELECT a13 + 1) AS a14, (SELECT a14 + 1) AS a15, (SELECT a15 + 1) AS a16, (SELECT a16 + 1) AS a17, (SELECT a17 + 1) AS a18, (SELECT a18 + 1) AS a19, (SELECT a19 + 1) AS a20
SELECT a20 AS x FROM (SELECT 0);

SELECT count(), max(x) FROM t_with_expansion_dst;

DROP TABLE t_with_expansion_dst;
