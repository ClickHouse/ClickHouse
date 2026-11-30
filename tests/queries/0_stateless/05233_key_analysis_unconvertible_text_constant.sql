-- Disable force_primary_key_reverse_order: checks the exact granule counts of index analysis
SET force_primary_key_reverse_order = 0;

-- Index analysis must read a text constant the way the comparison does.

DROP TABLE IF EXISTS t_unconvertible_monotonic;
DROP TABLE IF EXISTS t_unconvertible_hash;
SET session_timezone = 'UTC';
SET cast_string_to_date_time_mode = 'best_effort';
SET explain_query_plan_default = 'legacy';   -- for the Condition/Granules assertions
SET parallel_replicas_local_plan = 1;

DROP TABLE IF EXISTS t_unconvertible_monotonic;
DROP TABLE IF EXISTS t_unconvertible_hash;

CREATE TABLE t_unconvertible_monotonic (dt DateTime64(6), id Int32) ENGINE = MergeTree ORDER BY toYYYYMMDD(dt) SETTINGS index_granularity = 1;
CREATE TABLE t_unconvertible_hash (dt DateTime64(6), id Int32) ENGINE = MergeTree ORDER BY cityHash64(toHour(dt)) SETTINGS index_granularity = 1;

INSERT INTO t_unconvertible_monotonic VALUES ('2024-01-02 20:00:00', 1), ('2024-01-05 12:00:00', 2);
INSERT INTO t_unconvertible_hash VALUES ('2024-01-02 20:00:00', 1), ('2024-01-05 12:00:00', 2);

-- '2024-01-03 05:00:00+09:00' is the stored 2024-01-02 20:00:00Z, so a parse that drops the offset
-- would compute a key value one day off and skip the granule holding the row.
SELECT '-- monotonic chain key';
SELECT (SELECT count() FROM t_unconvertible_monotonic WHERE dt = '2024-01-03 05:00:00+09:00') AS pruned,
       (SELECT countIf(dt = '2024-01-03 05:00:00+09:00') FROM t_unconvertible_monotonic) AS honest;
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_unconvertible_monotonic WHERE dt = '2024-01-03 05:00:00+09:00')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

SELECT '-- non-monotonic deterministic key';
SELECT (SELECT count() FROM t_unconvertible_hash WHERE dt = '2024-01-03 05:00:00+09:00') AS pruned,
       (SELECT countIf(dt = '2024-01-03 05:00:00+09:00') FROM t_unconvertible_hash) AS honest;
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_unconvertible_hash WHERE dt = '2024-01-03 05:00:00+09:00')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

SELECT '-- a constant index analysis can convert still prunes';
SELECT (SELECT count() FROM t_unconvertible_monotonic WHERE dt = '2024-01-02 20:00:00') AS pruned,
       (SELECT countIf(dt = '2024-01-02 20:00:00') FROM t_unconvertible_monotonic) AS honest;
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_unconvertible_monotonic WHERE dt = '2024-01-02 20:00:00')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

-- The comparison reads '20240102' with `cast_string_to_date_time_mode` as 2024-01-02, the basic parser
-- as the Unix timestamp 20240102.
DROP TABLE IF EXISTS t_text_transform;
DROP TABLE IF EXISTS t_text_plain;
DROP TABLE IF EXISTS t_text_hash;
DROP TABLE IF EXISTS t_text_tuple;
DROP TABLE IF EXISTS t_text_array;
DROP TABLE IF EXISTS t_text_stats;

CREATE TABLE t_text_transform (dt DateTime) ENGINE = MergeTree ORDER BY toYYYYMMDD(dt) SETTINGS index_granularity = 1;
CREATE TABLE t_text_plain (dt DateTime) ENGINE = MergeTree ORDER BY dt SETTINGS index_granularity = 1;
CREATE TABLE t_text_hash (dt DateTime) ENGINE = MergeTree ORDER BY cityHash64(dt) SETTINGS index_granularity = 1;
CREATE TABLE t_text_tuple (t Tuple(DateTime, UInt8)) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 1;
CREATE TABLE t_text_array (a Array(DateTime)) ENGINE = MergeTree ORDER BY a SETTINGS index_granularity = 1;
CREATE TABLE t_text_stats (id UInt32, dt DateTime STATISTICS(basic)) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_text_transform VALUES ('2024-01-02 00:00:00'), ('2024-02-01 00:00:00');
INSERT INTO t_text_plain SELECT * FROM t_text_transform;
INSERT INTO t_text_hash SELECT * FROM t_text_transform;
INSERT INTO t_text_tuple SELECT (dt, 1) FROM t_text_transform;
INSERT INTO t_text_array SELECT [dt] FROM t_text_transform;
SYSTEM STOP MERGES t_text_stats;
INSERT INTO t_text_stats VALUES (1, '2024-01-02 00:00:00');
INSERT INTO t_text_stats VALUES (2, '2024-02-01 00:00:00');

SELECT '-- date-time text through a monotonic chain key';
SELECT (SELECT count() FROM t_text_transform WHERE dt = '20240102') AS pruned,
       (SELECT countIf(dt = '20240102') FROM t_text_transform) AS honest;
SELECT trim(explain)
FROM (EXPLAIN indexes = 1 SELECT count() FROM t_text_transform WHERE dt = '20240102')
WHERE trim(explain) ILIKE 'condition:%' OR trim(explain) ILIKE 'granules:%';

SELECT '-- date-time text on a plain key';
SELECT (SELECT count() FROM t_text_plain WHERE dt = '20240102'), (SELECT countIf(dt = '20240102') FROM t_text_plain);
SELECT (SELECT count() FROM t_text_plain WHERE dt != '20240102'), (SELECT countIf(dt != '20240102') FROM t_text_plain);
SELECT (SELECT count() FROM t_text_plain WHERE dt > '20240102'), (SELECT countIf(dt > '20240102') FROM t_text_plain);
SELECT (SELECT count() FROM t_text_plain WHERE '20240102' = dt), (SELECT countIf('20240102' = dt) FROM t_text_plain);

SELECT '-- date-time text on a hashed key';
SELECT (SELECT count() FROM t_text_hash WHERE dt = '20240102'), (SELECT countIf(dt = '20240102') FROM t_text_hash);

SELECT '-- date-time text in a tuple, and a whole text read as a tuple or an array';
SELECT (SELECT count() FROM t_text_tuple WHERE t = ('20240102', 1)), (SELECT countIf(t = ('20240102', 1)) FROM t_text_tuple);
SELECT (SELECT count() FROM t_text_tuple WHERE t = '(\'20240102\',1)'), (SELECT countIf(t = '(\'20240102\',1)') FROM t_text_tuple);
SELECT (SELECT count() FROM t_text_array WHERE a = '[\'20240102\']'), (SELECT countIf(a = '[\'20240102\']') FROM t_text_array);

SELECT '-- date-time text against statistics';
SELECT (SELECT count() FROM t_text_stats WHERE dt = '20240102'
        SETTINGS use_statistics_for_part_pruning = 1, min_marks_per_part_to_load_statistics = 0),
       (SELECT countIf(dt = '20240102') FROM t_text_stats);

SELECT '-- the mode decides the reading';
SELECT dt FROM t_text_plain WHERE dt = '01/02/2024' SETTINGS cast_string_to_date_time_mode = 'best_effort';
SELECT dt FROM t_text_plain WHERE dt = '01/02/2024' SETTINGS cast_string_to_date_time_mode = 'best_effort_us';
SELECT (SELECT count() FROM t_text_plain WHERE dt = '20240102' SETTINGS cast_string_to_date_time_mode = 'basic'),
       (SELECT countIf(dt = '20240102') FROM t_text_plain SETTINGS cast_string_to_date_time_mode = 'basic');

DROP TABLE t_unconvertible_monotonic;
DROP TABLE t_unconvertible_hash;
DROP TABLE t_text_transform;
DROP TABLE t_text_plain;
DROP TABLE t_text_hash;
DROP TABLE t_text_tuple;
DROP TABLE t_text_array;
DROP TABLE t_text_stats;
