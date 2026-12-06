-- The right columns of the residual filter are copied by key when the keys have many rows.
-- The results must not depend on the copy: fixed-size, `String` and `Nullable` filter columns,
-- batches under and over the size of the batched copy, and right rows that repeat.

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (k UInt32, a UInt16, s String, n Nullable(UInt16)) ENGINE = Memory;
CREATE TABLE r (k UInt32, b UInt16, t String, m Nullable(UInt16), id UInt32) ENGINE = Memory;

INSERT INTO l SELECT number % 20, (number * 7) % 50, toString(number % 13), if(number % 5 = 0, NULL, number % 40) FROM numbers(200);
INSERT INTO r SELECT number % 20, (number * 3) % 50, toString(number % 11), if(number % 7 = 0, NULL, number % 40), number FROM numbers(1000);
INSERT INTO r SELECT number % 20, (number * 3) % 50, toString(number % 11), if(number % 7 = 0, NULL, number % 40), number FROM numbers(1000);

-- Only `hash` copies the filter columns. With one thread an `ANY` join picks the same rows on every run.
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, join_use_nulls = 0, max_threads = 1;

SELECT 'INNER', 'l.a < r.b', count(), sum(cityHash64(l.*, r.*)) FROM l INNER JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 65409;
SELECT 'INNER', 'l.s < r.t', count(), sum(cityHash64(l.*, r.*)) FROM l INNER JOIN r ON l.k = r.k AND l.s < r.t SETTINGS max_block_size = 7;
SELECT 'LEFT', 'l.a < r.b', count(), sum(cityHash64(l.*, r.*)) FROM l LEFT JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 65409;
SELECT 'LEFT', 'l.n < r.m', count(), sum(cityHash64(l.*, r.*)) FROM l LEFT JOIN r ON l.k = r.k AND l.n < r.m SETTINGS max_block_size = 7;
SELECT 'RIGHT', 'l.a + 40 < r.b', count(), sum(cityHash64(l.*, r.*)) FROM l RIGHT JOIN r ON l.k = r.k AND l.a + 40 < r.b SETTINGS max_block_size = 65409;
SELECT 'RIGHT', 'l.s < r.t', count(), sum(cityHash64(l.*, r.*)) FROM l RIGHT JOIN r ON l.k = r.k AND l.s < r.t SETTINGS max_block_size = 7;
SELECT 'FULL', 'l.a < r.b', count(), sum(cityHash64(l.*, r.*)) FROM l FULL JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 65409;
SELECT 'FULL', 'l.n < r.m', count(), sum(cityHash64(l.*, r.*)) FROM l FULL JOIN r ON l.k = r.k AND l.n < r.m SETTINGS max_block_size = 7;
SELECT 'LEFT SEMI', 'l.a < r.b', count(), sum(cityHash64(l.*, r.*)) FROM l LEFT SEMI JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 65409;
SELECT 'LEFT SEMI', 'l.s < r.t', count(), sum(cityHash64(l.*, r.*)) FROM l LEFT SEMI JOIN r ON l.k = r.k AND l.s < r.t SETTINGS max_block_size = 7;
SELECT 'RIGHT SEMI', 'l.a < r.b', count(), sum(cityHash64(r.*)) FROM l RIGHT SEMI JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 65409;
SELECT 'RIGHT SEMI', 'l.a + 40 < r.b', count(), sum(cityHash64(r.*)) FROM l RIGHT SEMI JOIN r ON l.k = r.k AND l.a + 40 < r.b SETTINGS max_block_size = 7;
SELECT 'LEFT ANTI', 'l.n < r.m', count(), sum(cityHash64(l.*)) FROM l LEFT ANTI JOIN r ON l.k = r.k AND l.n < r.m SETTINGS max_block_size = 65409;
SELECT 'LEFT ANTI', 'l.a + 40 < r.b', count(), sum(cityHash64(l.*)) FROM l LEFT ANTI JOIN r ON l.k = r.k AND l.a + 40 < r.b SETTINGS max_block_size = 7;
SELECT 'RIGHT ANTI', 'l.s < r.t', count(), sum(cityHash64(r.*)) FROM l RIGHT ANTI JOIN r ON l.k = r.k AND l.s < r.t SETTINGS max_block_size = 65409;
SELECT 'RIGHT ANTI', 'l.a < r.b', count(), sum(cityHash64(r.*)) FROM l RIGHT ANTI JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 7;
SELECT 'INNER ANY', 'l.a < r.b', count(), sum(cityHash64(l.*, r.*)) FROM l INNER ANY JOIN r ON l.k = r.k AND l.a < r.b SETTINGS max_block_size = 65409;
SELECT 'INNER ANY', 'l.n < r.m', count(), sum(cityHash64(l.*, r.*)) FROM l INNER ANY JOIN r ON l.k = r.k AND l.n < r.m SETTINGS max_block_size = 7;

-- A replicated column copies a value for each row: the copy must not take the join over its limits.
SELECT 'replicated', count()
FROM (SELECT number + 100 AS k, toString(number) AS s FROM numbers(1)) AS p
LEFT SEMI JOIN
(
    SELECT number AS k, repeat(toString(number), 4096) AS s
    FROM numbers(10) ARRAY JOIN range(1000) AS j
) AS b ON p.k = b.k AND p.s != b.s
SETTINGS enable_join_runtime_filters = 0, query_plan_convert_join_to_in = 0, enable_lazy_columns_replication = 1,
    max_bytes_in_join = 5000000, max_memory_usage = 30000000;

DROP TABLE l;
DROP TABLE r;
