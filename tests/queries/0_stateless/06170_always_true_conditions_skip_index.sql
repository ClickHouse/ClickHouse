-- `optimize_skip_always_true_conditions`: a `minmax` skip index is not analyzed for a part where every conjunct
-- reading its columns is proven true for all rows by the partition min-max index.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET use_query_condition_cache = 0, use_query_cache = 0;
SET use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

DROP TABLE IF EXISTS atc_skip_index;

CREATE TABLE atc_skip_index
(
    k UInt64,
    d Date,
    s String,
    INDEX idx_d d TYPE minmax GRANULARITY 1,
    INDEX idx_kd (k, d) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree PARTITION BY toYYYYMM(d) ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi',
    add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0, auto_statistics_types = '';

SYSTEM STOP MERGES atc_skip_index;

-- Each month holds the days from the 15th to the 24th, the last 200 rows of a month are on the 25th.
INSERT INTO atc_skip_index SELECT number, toDate('2025-01-15') + if(number % 1000 >= 800, 10, number % 10), toString(number) FROM numbers(1000);
INSERT INTO atc_skip_index SELECT number, toDate('2025-02-15') + if(number % 1000 >= 800, 10, number % 10), toString(number) FROM numbers(1000, 1000);
INSERT INTO atc_skip_index SELECT number, toDate('2025-03-15') + if(number % 1000 >= 800, 10, number % 10), toString(number) FROM numbers(2000, 1000);

-- `idx_d` is skipped in February and March; `idx_kd` also reads `k`, on which no conjunct is proven.
SELECT 'conjunction';
SELECT count(), sum(k) FROM atc_skip_index WHERE d >= '2025-01-25' AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0, log_comment = 'atc_skip_index_off';
SELECT count(), sum(k) FROM atc_skip_index WHERE d >= '2025-01-25' AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'atc_skip_index_on';
SELECT count(), sum(k) FROM atc_skip_index WHERE d >= '2025-01-25' AND k % 3 = 0
SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 1, max_rows_to_read = 0, log_comment = 'atc_skip_index_on_data_read';

-- A conjunct on the index columns that is not proven keeps both indexes in January and March.
SELECT 'unproven conjunct';
SELECT count(), sum(k) FROM atc_skip_index WHERE d >= '2025-01-25' AND d < '2025-03-25'
SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0;
SELECT count(), sum(k) FROM atc_skip_index WHERE d >= '2025-01-25' AND d < '2025-03-25'
SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'atc_skip_index_unproven';

-- `indexHint` is a condition on the index columns too: the index drops granules of February, where the other condition is proven.
SELECT 'index hint';
SELECT uniqExact(k) < 1000 FROM atc_skip_index WHERE d >= '2025-01-25' AND indexHint(d = '2025-02-25')
SETTINGS optimize_skip_always_true_conditions = 0, use_skip_indexes_on_data_read = 0;
SELECT uniqExact(k) < 1000 FROM atc_skip_index WHERE d >= '2025-01-25' AND indexHint(d = '2025-02-25')
SETTINGS optimize_skip_always_true_conditions = 1, use_skip_indexes_on_data_read = 0, log_comment = 'atc_skip_index_hint';

SYSTEM FLUSH LOGS query_log;

SELECT 'events';
WITH
    (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'atc_skip_index' AND active AND partition = '202502') AS february_parts,
    (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'atc_skip_index' AND active AND partition = '202503') AS march_parts
SELECT
    log_comment,
    multiIf(
        log_comment = 'atc_skip_index_on', skipped = february_parts + march_parts,
        log_comment = 'atc_skip_index_on_data_read', skipped > 0,
        log_comment = 'atc_skip_index_unproven', skipped = 2 * february_parts,
        skipped = 0) AS skipped_as_expected
FROM (SELECT log_comment, ProfileEvents['SkipIndexAnalysisSkippedForAlwaysTrueParts'] AS skipped FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE 'atc_skip_index_%')
ORDER BY log_comment;

-- A skipped index would have dropped nothing.
SELECT 'selected marks';
SELECT uniqExact(ProfileEvents['SelectedMarks'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('atc_skip_index_off', 'atc_skip_index_on');

DROP TABLE atc_skip_index;
