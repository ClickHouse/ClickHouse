SET enable_analyzer = 1;

DROP TABLE IF EXISTS t_monotonic_in;
CREATE TABLE t_monotonic_in (i Int32, f Float64) ENGINE = Memory;
INSERT INTO t_monotonic_in VALUES (1, 4), (2, 5), (3, 6), (4, 7);

-- f >= 5 implies ceil(f) >= 3, so the optimizer checks whether the other conjuncts can throw.
SET optimize_comparisons_of_monotonic_functions = 1;
SELECT i FROM t_monotonic_in WHERE ceil(f) >= 3 AND f >= 5 AND i IN (SELECT number FROM numbers(3)) ORDER BY i;
SELECT i FROM t_monotonic_in WHERE ceil(f) >= 3 AND f >= 5 AND i NOT IN (SELECT number FROM numbers(3)) ORDER BY i;

SET optimize_comparisons_of_monotonic_functions = 0;
SELECT i FROM t_monotonic_in WHERE ceil(f) >= 3 AND f >= 5 AND i IN (SELECT number FROM numbers(3)) ORDER BY i;
SELECT i FROM t_monotonic_in WHERE ceil(f) >= 3 AND f >= 5 AND i NOT IN (SELECT number FROM numbers(3)) ORDER BY i;

DROP TABLE t_monotonic_in;
