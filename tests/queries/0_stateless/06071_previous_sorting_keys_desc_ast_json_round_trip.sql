-- A previous sorting key of a single descending column is an `ASTStorageOrderByElement`, as the sorting key is,
-- and it round-trips through AST JSON.
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x PREVIOUS ORDER BY x DESC'));
SELECT formatQueryFromJSON(parseQueryToJSON('CREATE TABLE t (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x PREVIOUS PRIMARY KEY y ORDER BY y DESC PREVIOUS ORDER BY (x DESC, y)'));
