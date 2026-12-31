-- With `max_threads = 1` and `enable_amac_in_hash_join = 'on'`, `INNER ANY JOIN` must match every key to its first left row, including key `0`.
-- In each 64-row group, keys repeat 31 rows apart so AMAC has duplicate lookups in flight together.

SET join_algorithm = 'hash', hash_join_layout = 'serial', any_join_distinct_right_table_keys = 0;
SET max_threads = 1, max_block_size = 4097, query_plan_join_swap_table = 0, enable_join_runtime_filters = 0;
SET enable_amac_in_hash_join = 'on', enable_join_fixed_hash_table_conversion = 0;

SELECT count(), countIf(l.i != 64 * intDiv(r.id, 31) + r.id % 31)
FROM
(
    SELECT number AS i, 31 * intDiv(number, 64) + number % 64 % 31 AS id,
        id * toUInt64(11400714819323198485) AS k
    FROM numbers(8195)
) AS l
INNER ANY JOIN
(
    SELECT number AS id, number * toUInt64(11400714819323198485) AS k FROM numbers(2097152)
) AS r ON l.k = r.k;

-- Joins that set used flags while the flags exceed L2 defer each match until its prefetched flag arrives.
-- A `serial` table is never preallocated: 600000 right keys grow it to 4194304 cells (4 MiB of flags).
-- Every matched right key has two rows, and some left keys have no match. `l.m` and `r.m` tell matched rows from defaults.
-- Each 1023-row block on the left is one search batch. Several of them end between two rows of one key, and the last one has
-- only 11 matches, fewer than the 32 that can wait.
-- The expected values on the right come from `GROUP BY` over both sides, without a join.
SET join_use_nulls = 0, max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_block_size = 1023, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;

DROP VIEW IF EXISTS amac_left;
DROP VIEW IF EXISTS amac_right;
DROP TABLE IF EXISTS amac_expected;

CREATE VIEW amac_left AS
SELECT number AS i, if(number < 8195, 31 * intDiv(number, 64) + number % 64 % 31, 3000000 + number) AS id,
    id * toUInt64(11400714819323198485) AS k, toUInt8(1) AS m
FROM numbers(8200);

CREATE VIEW amac_right AS
SELECT number AS v, number % 600000 AS id,
    id * toUInt64(11400714819323198485) AS k, toUInt8(1) AS m
FROM numbers(608192)
SETTINGS max_block_size = 65536;

CREATE TABLE amac_expected ENGINE = Memory AS
SELECT id, countIf(s = 0) AS cl, sumIf(x, s = 0) AS sl, minIf(x, s = 0) AS first_l, countIf(s = 1) AS cr, sumIf(x, s = 1) AS sr
FROM (SELECT id, i AS x, 0 AS s FROM amac_left UNION ALL SELECT id, v AS x, 1 AS s FROM amac_right)
GROUP BY id;

SELECT 'RIGHT ALL', count(), countIf(l.m = 1 AND l.k != r.k), sum(l.i), sum(r.v),
    (SELECT (sum(if(cr > 0, cr * greatest(cl, 1), 0)), 0, sum(cr * sl), sum(sr * greatest(cl, 1))) FROM amac_expected)
FROM amac_left AS l RIGHT ALL JOIN amac_right AS r ON l.k = r.k;

SELECT 'FULL ALL', count(), countIf(l.m = 1 AND r.m = 1 AND l.k != r.k), sum(l.i), sum(r.v),
    (SELECT (sum(if(cl > 0 AND cr > 0, cl * cr, cl + cr)), 0, sum(sl * greatest(cr, 1)), sum(sr * greatest(cl, 1))) FROM amac_expected)
FROM amac_left AS l FULL ALL JOIN amac_right AS r ON l.k = r.k;

SELECT 'RIGHT ANTI', count(), countIf(l.m = 1), sum(r.v),
    (SELECT (sum(if(cl = 0, cr, 0)), 0, sum(if(cl = 0, sr, 0))) FROM amac_expected)
FROM amac_left AS l RIGHT ANTI JOIN amac_right AS r ON l.k = r.k;

-- A matched right row takes the first left row of its key.
SELECT 'RIGHT SEMI', count(), countIf(l.i != 64 * intDiv(r.id, 31) + r.id % 31), sum(l.i), sum(r.v),
    (SELECT (sum(if(cl > 0, cr, 0)), 0, sum(if(cl > 0, cr * first_l, 0)), sum(if(cl > 0, sr, 0))) FROM amac_expected)
FROM amac_left AS l RIGHT SEMI JOIN amac_right AS r ON l.k = r.k;

SELECT 'RIGHT ANY', count(), countIf(l.m = 1 AND l.i != 64 * intDiv(r.id, 31) + r.id % 31), sum(l.i), sum(r.v),
    (SELECT (sum(cr), 0, sum(if(cl > 0, cr * first_l, 0)), sum(sr)) FROM amac_expected)
FROM amac_left AS l RIGHT ANY JOIN amac_right AS r ON l.k = r.k;

DROP VIEW amac_left;
DROP VIEW amac_right;
DROP TABLE amac_expected;
