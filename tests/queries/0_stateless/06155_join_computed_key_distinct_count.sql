SET use_statistics = 1, materialize_statistics_on_insert = 1;
SET min_marks_per_part_to_load_statistics = 0;
SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0;
SET query_plan_optimize_join_order_algorithm = 'dpsub,greedy', use_hash_table_stats_for_join_reordering = 0;
SET enable_join_runtime_filters = 0, enable_parallel_replicas = 0;

DROP TABLE IF EXISTS visits;
DROP TABLE IF EXISTS years;
DROP TABLE IF EXISTS selected_ids;

CREATE TABLE visits (id UInt64, d Date, ts DateTime('UTC'), sparse Date)
ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic,uniq_v2';
INSERT INTO visits SELECT
    number,
    toDate('2024-11-12') + toUInt32(number),
    toDateTime('2024-12-31 23:10:00', 'UTC') + number * 60,
    if(number % 2, toDate('2020-01-01'), toDate('2025-01-01'))
FROM numbers(100);

CREATE TABLE years (y UInt16) ENGINE = MergeTree ORDER BY y SETTINGS auto_statistics_types = 'basic,uniq_v2';
INSERT INTO years SELECT 2024 + number % 2 FROM numbers(4);
CREATE TABLE selected_ids (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic,uniq_v2';
INSERT INTO selected_ids SELECT number FROM numbers(20);

-- The 100 dates span two years. Joining `years` first would produce 200 rows.
-- Joining `selected_ids` first leaves 20 rows, then each year matches twice.
SELECT countIf(explain LIKE '%Output rows: estimated 20.00%'), countIf(explain LIKE '%Output rows: estimated 40.00%')
FROM (EXPLAIN SELECT count()
    FROM (SELECT id, toYear(d) AS yr FROM visits) AS v
    ALL INNER JOIN years AS y ON v.yr = y.y
    ALL INNER JOIN selected_ids AS s ON v.id = s.id);

-- Inline expressions have no projection to propagate the input statistics.
SELECT countIf(endsWith(explain, 'Selectivity: estimated (NDV) 0.5'))
FROM (EXPLAIN SELECT count() FROM visits AS a ALL INNER JOIN visits AS b ON toDate(a.ts) = toDate(b.ts));

-- A constant positive divisor bounds the number of unsigned remainders.
SELECT countIf(endsWith(explain, 'Selectivity: estimated (NDV) 0.1'))
FROM (EXPLAIN SELECT count() FROM (SELECT id % 10 AS bucket FROM visits) AS a
    ALL INNER JOIN visits AS b ON a.bucket = b.id % 10);

-- The sketch error allowance for nearly unique columns must not round 96 back up to 100.
SELECT countIf(endsWith(explain, 'Selectivity: estimated (NDV) 0.01042'))
FROM (EXPLAIN SELECT count() FROM (SELECT id % 96 AS bucket FROM visits) AS a
    ALL INNER JOIN (SELECT id % 96 AS bucket FROM visits) AS b ON a.bucket = b.bucket);

-- The six-year span must not inflate the measured count of two distinct dates.
SELECT countIf(endsWith(explain, 'Selectivity: estimated (NDV) 0.5'))
FROM (EXPLAIN SELECT count() FROM (SELECT toYear(sparse) AS yr FROM visits) AS a
    ALL INNER JOIN (SELECT toYear(sparse) AS yr FROM visits) AS b ON a.yr = b.yr);

-- The day of the month wraps inside the range, so its endpoints alone give no bound.
SELECT countIf(endsWith(explain, 'Selectivity: estimated (NDV) 0.01'))
FROM (EXPLAIN SELECT count() FROM (SELECT toDayOfMonth(d) AS dom FROM visits) AS a
    ALL INNER JOIN (SELECT toDayOfMonth(d) AS dom FROM visits) AS b ON a.dom = b.dom);

DROP TABLE selected_ids;
DROP TABLE years;
DROP TABLE visits;
