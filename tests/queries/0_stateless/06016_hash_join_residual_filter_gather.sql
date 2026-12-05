-- The hash join tests a condition beside the keys on the pairs of rows that match on the keys. Each join here is
-- compared with the pairs of an inner join followed by `WHERE`, which runs the condition as a filter after the join.
-- `ifNull` makes the checks the same for both values of `join_use_nulls`.

SET enable_analyzer = 1;
SET join_algorithm = 'hash';
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
-- The oracle keeps its `WHERE` as a filter after the join.
SET query_plan_merge_filter_into_join_condition = 0;

DROP TABLE IF EXISTS l_06016;
DROP TABLE IF EXISTS r_06016;
CREATE TABLE l_06016 (id UInt32, k Nullable(UInt32), v UInt32, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE r_06016 (id UInt32, k Nullable(UInt32), v UInt32, s LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY id;

-- Several parts, so the build side has several blocks; some keys are NULL.
INSERT INTO l_06016 SELECT number + 1, if(number % 11 = 0, NULL, number % 7), number % 13, toString(number % 5) FROM numbers(300);
INSERT INTO l_06016 SELECT number + 301, number % 7, number % 17, toString(number % 3) FROM numbers(200);
INSERT INTO r_06016 SELECT number + 1, if(number % 13 = 0, NULL, number % 7), number % 11, if(number % 9 = 0, NULL, toString(number % 4)) FROM numbers(250);
INSERT INTO r_06016 SELECT number + 251, number % 9, number % 19, toString(number % 6) FROM numbers(150);

-- Each oracle is stored once in a table, so each check runs only the join under test.
DROP TABLE IF EXISTS pairs_06016;
CREATE TABLE pairs_06016 ENGINE = Memory AS
    SELECT l.id AS lid, r.id AS rid FROM l_06016 AS l INNER JOIN r_06016 AS r ON l.k = r.k WHERE l.v > r.v AND l.s != r.s;

SELECT 'Number of pairs', count() > 100 FROM pairs_06016;

-- One query per join kind, run with settings that change how the pairs are collected and copied.
SELECT 'LEFT SEMI',
    (SELECT count(), sum(l.id) FROM l_06016 AS l LEFT SEMI JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM l_06016 WHERE id IN (SELECT lid FROM pairs_06016));
SELECT 'LEFT ANTI',
    (SELECT count(), sum(l.id) FROM l_06016 AS l LEFT ANTI JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM l_06016 WHERE id NOT IN (SELECT lid FROM pairs_06016));
SELECT 'RIGHT SEMI',
    (SELECT count(), sum(r.id) FROM l_06016 AS l RIGHT SEMI JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM r_06016 WHERE id IN (SELECT rid FROM pairs_06016));
SELECT 'RIGHT ANTI',
    (SELECT count(), sum(r.id) FROM l_06016 AS l RIGHT ANTI JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM pairs_06016));
-- Any valid pair can be returned, so the check is that each returned pair is one of them.
SELECT 'LEFT ANY',
    (SELECT count(), countIf(ifNull(r.id, 0) != 0),
        countIf(ifNull(r.id, 0) != 0 AND (l.id, ifNull(r.id, 0)) NOT IN (SELECT lid, rid FROM pairs_06016))
        FROM l_06016 AS l LEFT ANY JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), countIf(id IN (SELECT lid FROM pairs_06016)), 0 FROM l_06016);
SELECT 'LEFT ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l LEFT JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM pairs_06016)));
SELECT 'RIGHT ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l RIGHT JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM pairs_06016
        UNION ALL SELECT cityHash64(toUInt32(0), id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM pairs_06016)));
SELECT 'FULL ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l FULL JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM pairs_06016)
        UNION ALL SELECT cityHash64(toUInt32(0), id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM pairs_06016)));

SELECT 'Small output blocks: the probe stops in the middle of the candidate rows';
SET max_joined_block_size_rows = 7;
SELECT 'RIGHT SEMI',
    (SELECT count(), sum(r.id) FROM l_06016 AS l RIGHT SEMI JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM r_06016 WHERE id IN (SELECT rid FROM pairs_06016));
SELECT 'LEFT ANTI',
    (SELECT count(), sum(l.id) FROM l_06016 AS l LEFT ANTI JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM l_06016 WHERE id NOT IN (SELECT lid FROM pairs_06016));
SELECT 'FULL ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l FULL JOIN r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM pairs_06016)
        UNION ALL SELECT cityHash64(toUInt32(0), id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM pairs_06016)));
SET max_joined_block_size_rows = DEFAULT;

SELECT 'Keys with one row and keys with two rows in the same block';
-- `r.id % 300` gives one right row for the values from 100 to 299 and two right rows for the others.
DROP TABLE IF EXISTS mixed_pairs_06016;
CREATE TABLE mixed_pairs_06016 ENGINE = Memory AS
    SELECT l.id AS lid, r.id AS rid FROM l_06016 AS l INNER JOIN r_06016 AS r ON l.id = r.id % 300 WHERE l.v > r.v AND l.s != r.s;
SELECT 'Number of pairs', count() > 50 FROM mixed_pairs_06016;
SELECT 'LEFT SEMI',
    (SELECT count(), sum(l.id) FROM l_06016 AS l LEFT SEMI JOIN r_06016 AS r ON l.id = r.id % 300 AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM l_06016 WHERE id IN (SELECT lid FROM mixed_pairs_06016));
SELECT 'RIGHT ANTI',
    (SELECT count(), sum(r.id) FROM l_06016 AS l RIGHT ANTI JOIN r_06016 AS r ON l.id = r.id % 300 AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM mixed_pairs_06016));
SELECT 'FULL ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l FULL JOIN r_06016 AS r
        ON l.id = r.id % 300 AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM mixed_pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM mixed_pairs_06016)
        UNION ALL SELECT cityHash64(toUInt32(0), id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM mixed_pairs_06016)));
DROP TABLE IF EXISTS unique_pairs_06016;
CREATE TABLE unique_pairs_06016 ENGINE = Memory AS
    SELECT l.id AS lid, r.id AS rid FROM l_06016 AS l INNER JOIN r_06016 AS r ON l.id = r.id WHERE l.v > r.v;
SELECT 'Every key with one row: LEFT ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l LEFT JOIN r_06016 AS r
        ON l.id = r.id AND l.v > r.v)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM unique_pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM unique_pairs_06016)));
DROP TABLE unique_pairs_06016;
DROP TABLE mixed_pairs_06016;

SELECT 'Nested right columns, copied one row at a time, beside a column copied in a batch';
DROP VIEW IF EXISTS nested_r_06016;
CREATE VIEW nested_r_06016 AS
    SELECT id, k, v, range(v % 4) AS a, CAST(if(v % 2 = 0, toString(v), NULL), 'Variant(String, UInt8)') AS w,
        tuple(range(v % 3), v) AS t
    FROM r_06016;
DROP TABLE IF EXISTS nested_pairs_06016;
CREATE TABLE nested_pairs_06016 ENGINE = Memory AS
    SELECT l.id AS lid, r.id AS rid FROM l_06016 AS l INNER JOIN nested_r_06016 AS r ON l.k = r.k
    WHERE has(r.a, l.v % 4) AND l.v > r.v AND (r.w IS NULL OR variantElement(r.w, 'String') != toString(l.v)) AND length(r.t.1) + r.t.2 >= l.v % 5;
SELECT 'Number of pairs', count() > 100 FROM nested_pairs_06016;
SELECT 'LEFT SEMI',
    (SELECT count(), sum(l.id) FROM l_06016 AS l LEFT SEMI JOIN nested_r_06016 AS r
        ON l.k = r.k AND has(r.a, l.v % 4) AND l.v > r.v AND (r.w IS NULL OR variantElement(r.w, 'String') != toString(l.v)) AND length(r.t.1) + r.t.2 >= l.v % 5)
    = (SELECT count(), sum(id) FROM l_06016 WHERE id IN (SELECT lid FROM nested_pairs_06016));
SELECT 'RIGHT ANTI',
    (SELECT count(), sum(r.id) FROM l_06016 AS l RIGHT ANTI JOIN nested_r_06016 AS r
        ON l.k = r.k AND has(r.a, l.v % 4) AND l.v > r.v AND (r.w IS NULL OR variantElement(r.w, 'String') != toString(l.v)) AND length(r.t.1) + r.t.2 >= l.v % 5)
    = (SELECT count(), sum(id) FROM r_06016 WHERE id NOT IN (SELECT rid FROM nested_pairs_06016));
SELECT 'LEFT ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l LEFT JOIN nested_r_06016 AS r
        ON l.k = r.k AND has(r.a, l.v % 4) AND l.v > r.v AND (r.w IS NULL OR variantElement(r.w, 'String') != toString(l.v)) AND length(r.t.1) + r.t.2 >= l.v % 5)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM nested_pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM nested_pairs_06016)));
DROP TABLE nested_pairs_06016;
DROP VIEW nested_r_06016;

-- `Nullable(UInt32)` is wide enough for the lazy replication of `ARRAY JOIN`.
SELECT 'A replicated right column, copied one row at a time';
SELECT 'LEFT SEMI',
    (SELECT count(), sum(l.id) FROM l_06016 AS l LEFT SEMI JOIN
        (SELECT r.k, toNullable(r.v) AS v, r.s FROM r_06016 AS r ARRAY JOIN range(3) AS j) AS r
        ON l.k = r.k AND l.v > r.v AND l.s != r.s
        SETTINGS enable_lazy_columns_replication = 1)
    = (SELECT count(), sum(id) FROM l_06016 WHERE id IN (SELECT lid FROM pairs_06016));

SELECT 'A plain String right column with empty values, copied in a batch';
DROP VIEW IF EXISTS string_r_06016;
-- `CAST`, because `toString` keeps `LowCardinality`, and a `LowCardinality` column is copied one row at a time.
CREATE VIEW string_r_06016 AS SELECT id, k, v, CAST(ifNull(s, ''), 'String') AS s FROM r_06016;
SELECT 'Type', toTypeName(s) FROM string_r_06016 LIMIT 1;
DROP TABLE IF EXISTS string_pairs_06016;
CREATE TABLE string_pairs_06016 ENGINE = Memory AS
    SELECT l.id AS lid, r.id AS rid FROM l_06016 AS l INNER JOIN string_r_06016 AS r ON l.k = r.k WHERE l.v > r.v AND l.s != r.s;
SELECT 'Number of pairs', count() > 1024 FROM string_pairs_06016;
SELECT 'LEFT ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l LEFT JOIN string_r_06016 AS r
        ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM string_pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM string_pairs_06016)));
SELECT 'RIGHT SEMI',
    (SELECT count(), sum(r.id) FROM l_06016 AS l RIGHT SEMI JOIN string_r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s)
    = (SELECT count(), sum(id) FROM r_06016 WHERE id IN (SELECT rid FROM string_pairs_06016));
DROP TABLE string_pairs_06016;
DROP VIEW string_r_06016;

SELECT 'One left row with more than 1024 candidates, so one filter call copies them in a batch';
-- The pairs of one left row are never split between calls, so this holds for any block size. The left row with
-- `v = 0` matches no right row. The right row with the empty string fails `l.s != r.s`.
DROP TABLE IF EXISTS batch_l_06016;
DROP TABLE IF EXISTS batch_r_06016;
CREATE TABLE batch_l_06016 (id UInt32, k UInt32, v UInt32, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE batch_r_06016 (id UInt32, k UInt32, v UInt32, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO batch_l_06016 VALUES (1, 1, 1000, ''), (2, 1, 0, '');
INSERT INTO batch_r_06016 SELECT number + 1, 1, number, if(number = 0, '', toString(number % 3)) FROM numbers(1100);
SELECT 'LEFT ALL', count(), countIf(ifNull(r.id, 0) = 0), sum(r.id)
    FROM batch_l_06016 AS l LEFT JOIN batch_r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s;
SELECT 'LEFT SEMI', groupArray(l.id)
    FROM batch_l_06016 AS l LEFT SEMI JOIN batch_r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s;
SELECT 'LEFT ANTI', groupArray(l.id)
    FROM batch_l_06016 AS l LEFT ANTI JOIN batch_r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s;
SELECT 'RIGHT SEMI', count(), min(r.id), max(r.id)
    FROM batch_l_06016 AS l RIGHT SEMI JOIN batch_r_06016 AS r ON l.k = r.k AND l.v > r.v AND l.s != r.s;
DROP TABLE batch_l_06016;
DROP TABLE batch_r_06016;

SELECT 'Two disjuncts keep the check for rows that both match';
-- The oracle stays a cross join with a filter.
SET cross_to_inner_join_rewrite = 0;
DROP TABLE IF EXISTS or_pairs_06016;
CREATE TABLE or_pairs_06016 ENGINE = Memory AS
    SELECT l.id AS lid, r.id AS rid FROM l_06016 AS l CROSS JOIN r_06016 AS r
    WHERE (l.k = r.k AND l.v > r.v AND l.s != r.s) OR (l.v = r.v AND l.s != r.s);
SELECT 'LEFT ALL',
    (SELECT count(), sum(cityHash64(ifNull(l.id, 0), ifNull(r.id, 0))) FROM l_06016 AS l LEFT JOIN r_06016 AS r
        ON (l.k = r.k AND l.v > r.v AND l.s != r.s) OR (l.v = r.v AND l.s != r.s))
    = (SELECT count(), sum(h) FROM (
        SELECT cityHash64(lid, rid) AS h FROM or_pairs_06016
        UNION ALL SELECT cityHash64(id, toUInt32(0)) FROM l_06016 WHERE id NOT IN (SELECT lid FROM or_pairs_06016)));
DROP TABLE or_pairs_06016;

DROP TABLE pairs_06016;
DROP TABLE l_06016;
DROP TABLE r_06016;
