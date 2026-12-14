-- `optimize_skip_always_true_conditions`: a conjunct of PREWHERE that the partition min-max index proves true
-- for all rows of a part is not evaluated in that part, and a column only it reads is not read.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET use_query_condition_cache = 0, use_query_cache = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS atc_prewhere;

CREATE TABLE atc_prewhere (k UInt64, d Date, s String)
ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0,
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0, auto_statistics_types = '';

SYSTEM STOP MERGES atc_prewhere;

-- Each month holds the days from the 15th to the 24th.
INSERT INTO atc_prewhere SELECT number, toDate('2025-01-15') + number % 10, toString(number) FROM numbers(1000);
INSERT INTO atc_prewhere SELECT number, toDate('2025-02-15') + number % 10, toString(number) FROM numbers(1000, 1000);
INSERT INTO atc_prewhere SELECT number, toDate('2025-03-15') + number % 10, toString(number) FROM numbers(2000, 1000);

-- `d >= '2025-01-20'` is true for all rows of February and March, but not of January.
SELECT 'some conjuncts proven';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20' AND s LIKE '%7%'
SETTINGS optimize_skip_always_true_conditions = 0, log_comment = 'atc_prewhere_partial_off';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20' AND s LIKE '%7%'
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_prewhere_partial_on';

-- All conjuncts are proven in February and March, which are read without PREWHERE, and one in January.
SELECT 'all conjuncts proven';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20' AND d < '2025-04-01'
SETTINGS optimize_skip_always_true_conditions = 0, log_comment = 'atc_prewhere_all_off';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20' AND d < '2025-04-01'
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_prewhere_all_on';

-- A single condition, not a conjunction.
SELECT 'single condition';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20'
SETTINGS optimize_skip_always_true_conditions = 0, log_comment = 'atc_prewhere_single_off';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20'
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_prewhere_single_on';

-- The proven column is also read after PREWHERE, and the PREWHERE column is kept.
SELECT 'columns needed after PREWHERE';
SELECT d >= '2025-01-20' AND k % 3 = 0 AS c, count(), sum(k), max(d) FROM atc_prewhere PREWHERE c GROUP BY c
SETTINGS optimize_skip_always_true_conditions = 0;
SELECT d >= '2025-01-20' AND k % 3 = 0 AS c, count(), sum(k), max(d) FROM atc_prewhere PREWHERE c GROUP BY c
SETTINGS optimize_skip_always_true_conditions = 1;

-- A disjunction proves nothing per part.
SELECT 'disjunction';
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20' OR s = '7'
SETTINGS optimize_skip_always_true_conditions = 0;
SELECT count(), sum(k) FROM atc_prewhere PREWHERE d >= '2025-01-20' OR s = '7'
SETTINGS optimize_skip_always_true_conditions = 1, log_comment = 'atc_prewhere_disjunction_on';

-- A condition that uses all queried columns moves to PREWHERE only if some part proves it.
SELECT 'move to PREWHERE';
SELECT count() FROM (EXPLAIN actions = 1 SELECT d FROM atc_prewhere WHERE d >= '2025-01-20')
WHERE explain LIKE '%Prewhere filter column%'
SETTINGS optimize_move_to_prewhere = 1, optimize_skip_always_true_conditions = 0;
SELECT count() FROM (EXPLAIN actions = 1 SELECT d FROM atc_prewhere WHERE d >= '2025-01-20')
WHERE explain LIKE '%Prewhere filter column%'
SETTINGS optimize_move_to_prewhere = 1, optimize_skip_always_true_conditions = 1;
SELECT count() FROM (EXPLAIN actions = 1 SELECT d FROM atc_prewhere WHERE d >= '2025-03-20')
WHERE explain LIKE '%Prewhere filter column%'
SETTINGS optimize_move_to_prewhere = 1, optimize_skip_always_true_conditions = 1;
SELECT count(), max(d) FROM (SELECT d FROM atc_prewhere WHERE d >= '2025-01-20')
SETTINGS optimize_move_to_prewhere = 1, optimize_skip_always_true_conditions = 1, log_comment = 'atc_prewhere_moved_on';

SYSTEM FLUSH LOGS query_log;

SELECT 'events';
WITH
    (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'atc_prewhere' AND active AND partition = '202501') AS january_parts,
    (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'atc_prewhere' AND active AND partition IN ('202502', '202503')) AS proven_parts
SELECT
    log_comment,
    skipped = multiIf(
        log_comment LIKE '%_off', 0,
        log_comment = 'atc_prewhere_all_on', 2 * proven_parts + january_parts,
        log_comment = 'atc_prewhere_disjunction_on', 0,
        proven_parts) AS skipped_as_expected
FROM (SELECT log_comment, ProfileEvents['PrewhereConditionsSkippedAsAlwaysTrue'] AS skipped FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'atc_prewhere_%')
ORDER BY log_comment;

-- The column `d` is not read in the parts where the only conjunct reading it is proven.
SELECT 'bytes read';
SELECT
    replaceOne(a.log_comment, '_on', '') AS query,
    a.read_rows = b.read_rows,
    a.read_bytes < b.read_bytes
FROM
    (SELECT log_comment, read_rows, read_bytes FROM system.query_log
     WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'atc_prewhere_%_on') AS a
INNER JOIN
    (SELECT log_comment, read_rows, read_bytes FROM system.query_log
     WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'atc_prewhere_%_off') AS b
ON replaceOne(a.log_comment, '_on', '') = replaceOne(b.log_comment, '_off', '')
ORDER BY query;

DROP TABLE atc_prewhere;
