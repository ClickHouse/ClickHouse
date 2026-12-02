-- Tags: no-parallel
-- no-parallel: rewrite rules are global server state

-- Regression: `ASTSystemQuery` keeps the targets of the Amber node and volume commands in
-- `amber_params`, outside `children`, and its tree hash did not fold them in. The rule matcher treats
-- an equal tree hash of an audited AST class as an exact match, so a rule for one Amber node or volume
-- also rejected statements targeting other nodes or volumes. `EXPLAIN AST` only parses the statement,
-- so no system operation is executed; a statement that is not rejected prints its AST (`SYSTEM query`).

CREATE RULE rule_amber_node AS (EXPLAIN AST SYSTEM DROP AMBER NODE 'node_a') REJECT WITH 'node-a-only';
SET query_rules = 'rule_amber_node';
EXPLAIN AST SYSTEM DROP AMBER NODE 'node_a'; -- { serverError REWRITE_RULE_REJECTION }
EXPLAIN AST SYSTEM DROP AMBER NODE 'node_b';
SELECT 'amber node: a different node is not over-matched';
SET query_rules = '';
DROP RULE rule_amber_node;

CREATE RULE rule_amber_allocate AS (EXPLAIN AST SYSTEM ALLOCATE AMBER VOLUME IN CLUSTER 1) REJECT WITH 'cluster-1-only';
SET query_rules = 'rule_amber_allocate';
EXPLAIN AST SYSTEM ALLOCATE AMBER VOLUME IN CLUSTER 1; -- { serverError REWRITE_RULE_REJECTION }
EXPLAIN AST SYSTEM ALLOCATE AMBER VOLUME IN CLUSTER 2;
SELECT 'amber allocate: a different cluster is not over-matched';
SET query_rules = '';
DROP RULE rule_amber_allocate;

CREATE RULE rule_amber_create AS (EXPLAIN AST SYSTEM CREATE AMBER VOLUME 1 IN CLUSTER 2 SHARDS 3 SEGMENTS 4) REJECT WITH 'exact-volume-only';
SET query_rules = 'rule_amber_create';
EXPLAIN AST SYSTEM CREATE AMBER VOLUME 1 IN CLUSTER 2 SHARDS 3 SEGMENTS 4; -- { serverError REWRITE_RULE_REJECTION }
EXPLAIN AST SYSTEM CREATE AMBER VOLUME 9 IN CLUSTER 2 SHARDS 3 SEGMENTS 4;
EXPLAIN AST SYSTEM CREATE AMBER VOLUME 1 IN CLUSTER 9 SHARDS 3 SEGMENTS 4;
EXPLAIN AST SYSTEM CREATE AMBER VOLUME 1 IN CLUSTER 2 SHARDS 9 SEGMENTS 4;
EXPLAIN AST SYSTEM CREATE AMBER VOLUME 1 IN CLUSTER 2 SHARDS 3 SEGMENTS 9;
SELECT 'amber create: a different volume, cluster, shard count or segment count is not over-matched';
SET query_rules = '';
DROP RULE rule_amber_create;

CREATE RULE rule_amber_drop AS (EXPLAIN AST SYSTEM DROP AMBER VOLUME 1 FROM CLUSTER 2) REJECT WITH 'exact-volume-only';
SET query_rules = 'rule_amber_drop';
EXPLAIN AST SYSTEM DROP AMBER VOLUME 1 FROM CLUSTER 2; -- { serverError REWRITE_RULE_REJECTION }
EXPLAIN AST SYSTEM DROP AMBER VOLUME 9 FROM CLUSTER 2;
EXPLAIN AST SYSTEM DROP AMBER VOLUME 1 FROM CLUSTER 9;
SELECT 'amber drop: a different volume or cluster is not over-matched';
SET query_rules = '';
DROP RULE rule_amber_drop;
