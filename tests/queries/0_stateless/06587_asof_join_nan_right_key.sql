-- https://github.com/ClickHouse/ClickHouse/issues/137359
-- Hash ASOF JOIN: a right row whose ASOF key is NaN is never a match, and the other right rows
-- match as if the NaN rows were absent. Before the fix a NaN broke the sort of the right rows,
-- so the search could miss the finite match.

-- One stream keeps the insertion order, which decides ties. Misses show as `r.i = 0`.
SET max_threads = 1, join_use_nulls = 0;

DROP TABLE IF EXISTS asof_nan_l;
DROP TABLE IF EXISTS asof_nan_r;

CREATE TABLE asof_nan_l (j UInt32, k UInt32, t Float64) ENGINE = Memory;
CREATE TABLE asof_nan_r (k UInt32, t Float64, i UInt32) ENGINE = Memory;

INSERT INTO asof_nan_l VALUES
    (1, 1, 2), (2, 2, 2), (3, 3, 2), (4, 4, 2), (5, 5, 2), (6, 6, 2),
    (7, 7, 2), (8, 8, 2), (9, 9, 2),
    (10, 10, 2), (11, 10, 2.5),
    (12, 11, 2), (13, 11, inf), (14, 11, -inf);

-- k 1-6: the right keys [3, nan, 1] in every insertion order.
-- k 7: only NaN. k 8: a single NaN. k 9: no NaN.
-- k 10: equal keys next to NaN, for the tie rule: the last inserted for `>` and `>=`, the first for `<` and `<=`.
-- k 11: infinities.
INSERT INTO asof_nan_r VALUES
    (1, 3, 1), (1, nan, 2), (1, 1, 3),
    (2, 3, 4), (2, 1, 5), (2, nan, 6),
    (3, nan, 7), (3, 3, 8), (3, 1, 9),
    (4, nan, 10), (4, 1, 11), (4, 3, 12),
    (5, 1, 13), (5, 3, 14), (5, nan, 15),
    (6, 1, 16), (6, nan, 17), (6, 3, 18),
    (7, nan, 19), (7, nan, 20),
    (8, nan, 21),
    (9, 3, 22), (9, 1, 23),
    (10, 2, 24), (10, nan, 25), (10, 2, 26), (10, 1, 27), (10, nan, 28), (10, 3, 29), (10, 3, 30),
    (11, inf, 31), (11, nan, 32), (11, -inf, 33), (11, nan, 34);


SET join_algorithm = 'hash';

-- The matched right row `i` of each left row `j`, for `LEFT` and then `INNER`.
SELECT 'hash', 'Float64', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'hash', 'Float64', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'hash', 'Float64', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'hash', 'Float64', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);
SELECT 'hash', 'Float32', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'hash', 'Float32', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'hash', 'Float32', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'hash', 'Float32', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);
SELECT 'hash', 'BFloat16', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'hash', 'BFloat16', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'hash', 'BFloat16', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'hash', 'BFloat16', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);
SELECT 'hash', 'Nullable(Float64)', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'hash', 'Nullable(Float64)', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'hash', 'Nullable(Float64)', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'hash', 'Nullable(Float64)', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);

-- Random finite keys with NaN mixed in: the result equals the one over the finite keys only.
SELECT 'hash', 'random', '>', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t > r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t > r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t > r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t > r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t > r.t));
SELECT 'hash', 'random', '>=', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t >= r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t >= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t >= r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t >= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t >= r.t));
SELECT 'hash', 'random', '<', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t < r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t < r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t < r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t < r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t < r.t));
SELECT 'hash', 'random', '<=', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t <= r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t <= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t <= r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t <= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t <= r.t));

SET join_algorithm = 'parallel_hash';

-- The matched right row `i` of each left row `j`, for `LEFT` and then `INNER`.
SELECT 'parallel_hash', 'Float64', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'parallel_hash', 'Float64', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'parallel_hash', 'Float64', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'parallel_hash', 'Float64', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float64') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float64') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);
SELECT 'parallel_hash', 'Float32', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'parallel_hash', 'Float32', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'parallel_hash', 'Float32', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'parallel_hash', 'Float32', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Float32') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Float32') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);
SELECT 'parallel_hash', 'BFloat16', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'parallel_hash', 'BFloat16', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'parallel_hash', 'BFloat16', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'parallel_hash', 'BFloat16', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'BFloat16') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'BFloat16') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);
SELECT 'parallel_hash', 'Nullable(Float64)', '>',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t > r.t);
SELECT 'parallel_hash', 'Nullable(Float64)', '>=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t >= r.t);
SELECT 'parallel_hash', 'Nullable(Float64)', '<',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t < r.t);
SELECT 'parallel_hash', 'Nullable(Float64)', '<=',
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l LEFT ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t),
    (SELECT arraySort(groupArray((l.j, r.i))) FROM (SELECT j, k, CAST(t, 'Nullable(Float64)') AS t FROM asof_nan_l) AS l INNER ASOF JOIN (SELECT k, CAST(t, 'Nullable(Float64)') AS t, i FROM asof_nan_r) AS r ON l.k = r.k AND l.t <= r.t);

-- Random finite keys with NaN mixed in: the result equals the one over the finite keys only.
SELECT 'parallel_hash', 'random', '>', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t > r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t > r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t > r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t > r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t > r.t));
SELECT 'parallel_hash', 'random', '>=', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t >= r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t >= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t >= r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t >= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t >= r.t));
SELECT 'parallel_hash', 'random', '<', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t < r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t < r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t < r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t < r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t < r.t));
SELECT 'parallel_hash', 'random', '<=', countIf(r_i != 0), count() FROM (SELECT l.j, r.i AS r_i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t <= r.t);
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t <= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t <= r.t));
SELECT count() FROM ((SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700)) WHERE NOT isNaN(t)) AS r ON l.k = r.k AND l.t <= r.t) EXCEPT (SELECT l.j, r.i FROM (SELECT number AS j, number % 7 AS k, (cityHash64(number, 1) % 1100) / 10 - 5 AS t FROM numbers(300)) AS l LEFT ASOF JOIN (SELECT k, t, i FROM (SELECT number % 7 AS k, if(cityHash64(number, 2) % 5 = 0, nan, (cityHash64(number) % 500) / 5) AS t, number + 1 AS i FROM numbers(700))) AS r ON l.k = r.k AND l.t <= r.t));

DROP TABLE asof_nan_l;
DROP TABLE asof_nan_r;
