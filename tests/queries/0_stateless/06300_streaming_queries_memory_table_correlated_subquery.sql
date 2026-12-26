-- A correlated subquery over a bounded `Memory` stream clones the read step when `correlated_subqueries_use_in_memory_buffer` is disabled.

SET enable_streaming_queries = 1;
SET allow_experimental_correlated_subqueries = 1;

DROP TABLE IF EXISTS memory_correlated;
CREATE TABLE memory_correlated (k UInt64) ENGINE = Memory;
INSERT INTO memory_correlated VALUES (1), (2);

SELECT k, (SELECT sum(number) FROM numbers(3) WHERE number < memory_correlated.k) AS x
FROM memory_correlated STREAM BOUNDED
ORDER BY k
SETTINGS correlated_subqueries_use_in_memory_buffer = 0;

SELECT k, (SELECT sum(number) FROM numbers(3) WHERE number < memory_correlated.k) AS x
FROM memory_correlated STREAM BOUNDED
ORDER BY k
SETTINGS correlated_subqueries_use_in_memory_buffer = 1;

DROP TABLE memory_correlated;
