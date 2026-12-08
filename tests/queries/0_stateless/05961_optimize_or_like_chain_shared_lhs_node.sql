-- Branches of an OR-LIKE chain are grouped by the content of the left-hand side, whether the nodes are shared or not.
SET optimize_or_like_chain = 1, optimize_or_like_chain_min_substrings = 4;

DROP TABLE IF EXISTS t;
CREATE TABLE t (s String) ENGINE = Memory;
INSERT INTO t VALUES ('a'), ('B'), ('xyz'), ('cd'), ('');

-- A: one shared column node
SELECT countIf(explain ILIKE '%function_name: multiSearchAny,%') FROM (EXPLAIN QUERY TREE SELECT count() FROM (SELECT DISTINCT s AS h FROM t) WHERE h LIKE '%a%' OR h LIKE '%b%' OR h LIKE '%c%' OR h LIKE '%d%');
-- B: equal expressions in distinct nodes
SELECT countIf(explain ILIKE '%function_name: multiSearchAny,%') FROM (EXPLAIN QUERY TREE SELECT count() FROM (SELECT DISTINCT s AS h FROM t) WHERE lower(h) LIKE '%a%' OR lower(h) LIKE '%b%' OR lower(h) LIKE '%c%' OR lower(h) LIKE '%d%');
-- C: two left-hand sides, interleaved, the shared node second
SELECT countIf(explain ILIKE '%function_name: multiSearchAny,%') FROM (EXPLAIN QUERY TREE SELECT count() FROM (SELECT DISTINCT s AS h FROM t) WHERE lower(h) LIKE '%b%' OR h LIKE '%a%' OR lower(h) LIKE '%c%' OR h LIKE '%x%' OR lower(h) LIKE '%d%' OR h LIKE '%y%' OR lower(h) LIKE '%q%' OR h LIKE '%z%');
-- results match the original chains
SELECT count() FROM (SELECT DISTINCT s AS h FROM t) WHERE lower(h) LIKE '%b%' OR h LIKE '%a%' OR lower(h) LIKE '%c%' OR h LIKE '%x%' OR lower(h) LIKE '%d%' OR h LIKE '%y%' OR lower(h) LIKE '%q%' OR h LIKE '%z%';
SELECT count() FROM (SELECT DISTINCT s AS h FROM t) WHERE lower(h) LIKE '%b%' OR h LIKE '%a%' OR lower(h) LIKE '%c%' OR h LIKE '%x%' OR lower(h) LIKE '%d%' OR h LIKE '%y%' OR lower(h) LIKE '%q%' OR h LIKE '%z%' SETTINGS optimize_or_like_chain = 0;

DROP TABLE t;
