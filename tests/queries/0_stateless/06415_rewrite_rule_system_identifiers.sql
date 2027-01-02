-- Tags: no-parallel
-- Rewrite rules are global server state.

CREATE RULE rule_prewarm_index AS
    (EXPLAIN AST SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE a INDEX b)
    REJECT WITH 'blocked';
SET query_rules = 'rule_prewarm_index';

EXPLAIN AST SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE a INDEX b; -- { serverError REWRITE_RULE_REJECTION }
EXPLAIN AST SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE a INDEX c;
-- The same two identifiers here denote the database and table.
EXPLAIN AST SYSTEM PREWARM VECTOR SIMILARITY INDEX CACHE FOR TABLE a.b;

SET query_rules = '';
DROP RULE rule_prewarm_index;

-- `FROM DATABASE a` and `FROM TABLE a` both have a single identifier child.
CREATE RULE rule_drop_replica_database AS
    (EXPLAIN AST SYSTEM DROP REPLICA 'r' FROM DATABASE a)
    REJECT WITH 'blocked';
SET query_rules = 'rule_drop_replica_database';

EXPLAIN AST SYSTEM DROP REPLICA 'r' FROM DATABASE a; -- { serverError REWRITE_RULE_REJECTION }
EXPLAIN AST SYSTEM DROP REPLICA 'r' FROM TABLE a;

SET query_rules = '';
DROP RULE rule_drop_replica_database;
