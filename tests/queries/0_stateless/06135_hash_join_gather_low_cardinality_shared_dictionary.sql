-- Blocks read from one wide part share its dictionary. The join output keeps that dictionary until the rows come
-- from another part. Each case compares a `LowCardinality` column of the result with a plain copy.

SET query_plan_join_swap_table = 0;

-- Two wide parts, with dictionaries of 1-byte and 2-byte indexes. `kn` is `NULL` in runs of three rows.
CREATE TABLE parts_right
(
    k UInt64,
    kn Nullable(UInt64) DEFAULT if(k % 100 >= 97, NULL, k),
    s_plain String,
    s LowCardinality(String) DEFAULT s_plain,
    a_plain Array(String),
    a Array(LowCardinality(String)) DEFAULT a_plain
)
ENGINE = MergeTree PARTITION BY k < 3000 ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO parts_right (k, s_plain, a_plain)
    SELECT number AS k, if(k % 97 = 5, '', concat('p', toString(k % 300))), arrayMap(i -> concat('u', toString((k + i) % 250)), range(k % 5))
    FROM numbers(3000);
INSERT INTO parts_right (k, s_plain, a_plain)
    SELECT 3000 + number AS k, concat('q', toString(k % 200)), arrayMap(i -> concat('w', toString((k + i) % 400)), range(k % 3))
    FROM numbers(2000);

-- One block: consecutive keys of the first part, then of the second part.
CREATE TABLE parts_left (k UInt64) ENGINE = Memory;
INSERT INTO parts_left SELECT if(number < 1000, number, 2000 + number)
    FROM numbers(2000) SETTINGS max_block_size = 2000, max_threads = 1, max_insert_threads = 1;

SELECT 'rows of two parts', count(), countIf(r.s != r.s_plain) FROM parts_left AS l LEFT JOIN parts_right AS r ON l.k = r.k;
SELECT 'rows of one part, then rows not joined', count(), countIf(r.s != r.s_plain) FROM (SELECT k FROM parts_left WHERE k BETWEEN 3000 AND 4999) AS l RIGHT JOIN parts_right AS r ON l.k = r.kn;
SELECT 'arrays of two parts', count(), countIf(CAST(r.a, 'Array(String)') != r.a_plain) FROM parts_left AS l LEFT JOIN parts_right AS r ON l.k = r.k;
SELECT 'arrays of one part', count(), countIf(CAST(r.a, 'Array(String)') != r.a_plain) FROM (SELECT k FROM parts_left WHERE k BETWEEN 3000 AND 4999) AS l LEFT JOIN parts_right AS r ON l.k = r.k;

DROP TABLE parts_right, parts_left;
