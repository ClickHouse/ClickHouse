-- Tags: shard
-- A pushed down filter on an expression column must not exceed the AST limits of the shards.

-- The predicate is pushed as an AST only when the remote query is sent as text.
SET serialize_query_plan = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (number UInt64, k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t SELECT number, number + 1 FROM numbers(3);

SELECT count() FROM (SELECT k, (number + 1) * (number + 2) * (number + 3) * (number + 4) * (number + 5) AS x
    FROM remote('127.0.0.{2,3}', currentDatabase(), t) ORDER BY k)
WHERE k > 1 AND x != 1 AND x > 2 AND x % 2 = 0 AND x % 3 = 0 AND x % 4 = 0 AND x % 5 = 0 AND x % 6 = 0 AND x % 8 = 0
SETTINGS max_ast_elements = 200, allow_push_predicate_ast_for_distributed_subqueries = 1;

SELECT number FROM (SELECT k, k + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 AS number
    FROM remote('127.0.0.{2,3}', currentDatabase(), t) ORDER BY k)
WHERE number + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 = 19
SETTINGS max_ast_depth = 32, allow_push_predicate_ast_for_distributed_subqueries = 1;

-- The filter is a column of the subquery that is an expression itself.
SELECT count() FROM (
    SELECT number + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 > 0 AS x
    FROM remote('127.0.0.{2,3}', numbers(3)) ORDER BY number)
WHERE x
SETTINGS prefer_localhost_replica = 0, max_ast_elements = 140, allow_push_predicate_ast_for_distributed_subqueries = 1;

-- The remote query itself takes most of `max_ast_elements`.
SELECT * FROM (
    SELECT number + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 + 1 AS x,
        number + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 + 2 AS y,
        number + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 + 3 AS z
    FROM remote('127.0.0.{2,3}', numbers(3)) ORDER BY number)
WHERE x > 1
ORDER BY ALL
SETTINGS prefer_localhost_replica = 0, max_ast_elements = 200, allow_push_predicate_ast_for_distributed_subqueries = 1;

-- The shard parses the query under an `ASTSelectWithUnionQuery` and an `ASTExpressionList`, which are counted too.
SELECT count() FROM (
    SELECT number + 1 + 1 + 1 + 1 + 1 AS x
    FROM remote('127.0.0.{2,3}', numbers(3)) ORDER BY number)
WHERE x > 1
SETTINGS prefer_localhost_replica = 0, max_ast_elements = 49, allow_push_predicate_ast_for_distributed_subqueries = 1;

-- A folded array of tuples is a single literal on the initiator, but the shard parses it back into a literal per tuple.
SELECT count() FROM (
    SELECT number AS x
    FROM remote('127.0.0.{2,3}', numbers(3)) ORDER BY number)
WHERE has(arrayZip(range(200), range(200)), (x, x))
SETTINGS prefer_localhost_replica = 0, max_ast_elements = 150, allow_push_predicate_ast_for_distributed_subqueries = 1;

DROP TABLE t;
