-- JOIN runtime filter read-time part pruning using column statistics.
-- Key types are covered by `06564_join_runtime_filter_statistics_part_pruning_types`,
-- safety gates by `06565_join_runtime_filter_statistics_part_pruning_safety_gates`.

SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET use_skip_indexes_on_data_read = 1;
SET use_statistics_for_part_pruning = 1;
SET materialize_statistics_on_insert = 1;
SET join_runtime_filter_min_probe_rows = 0;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'false';
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;
SET use_query_condition_cache = 0;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET min_marks_per_part_to_load_statistics = 0;

DROP ROW POLICY IF EXISTS rf_stats_policy ON rf_stats_fact;
DROP TABLE IF EXISTS rf_stats_fact, rf_stats_cold, rf_stats_dim, rf_stats_comp_pk, rf_stats_pk_before_stats;

-- 10 parts on non-PK `k`, no skip index.
CREATE TABLE rf_stats_fact (p UInt8, id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = 'basic', prewarm_statistics_cache = 0;

INSERT INTO rf_stats_fact
SELECT intDiv(number, 1000), number, number, number FROM numbers(10000);

CREATE TABLE rf_stats_dim (k UInt64, tag String) ENGINE = MergeTree ORDER BY k;
INSERT INTO rf_stats_dim SELECT number, if(number >= 5000 AND number < 5050, 'hot', 'cold') FROM numbers(10000);

-- Exact IN-set versus statistics pruning off.
SELECT 'exact_on', count(), sum(f.v)
FROM rf_stats_fact AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_05876_exact_on';

SELECT 'exact_off', count(), sum(f.v)
FROM rf_stats_fact AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS use_statistics_for_part_pruning = 0, log_comment = 'rf_stats_05876_exact_off';

-- Range envelope when the exact set overflows.
SELECT 'range_on', count(), sum(f.v)
FROM rf_stats_fact AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS join_runtime_filter_exact_values_limit = 10, log_comment = 'rf_stats_05876_range_on';

-- Disjoint keys drop every granule; an empty build returns 0.
SELECT 'disjoint_all_pruned', count()
FROM rf_stats_fact AS f INNER JOIN (SELECT toUInt64(999999) AS k) AS d ON f.k = d.k
SETTINGS log_comment = 'rf_stats_05876_disjoint_all_pruned';

SELECT 'empty_build', count()
FROM rf_stats_fact AS f LEFT SEMI JOIN (SELECT k FROM rf_stats_dim WHERE tag = 'none') AS d ON f.k = d.k;

-- Refiner on and off read the same rows.
SELECT 'refiner_on', count(), sum(f.v)
FROM rf_stats_fact AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS use_indexes_refiner_in_read_pools = 1, log_comment = 'rf_stats_05876_refiner_on';

SELECT 'refiner_off', count(), sum(f.v)
FROM rf_stats_fact AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS use_indexes_refiner_in_read_pools = 0, log_comment = 'rf_stats_05876_refiner_off';

-- Cold start. `use_statistics = 0` keeps planning from loading estimates into memory.
CREATE TABLE rf_stats_cold (p UInt8, id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = 'basic', prewarm_statistics_cache = 0;

INSERT INTO rf_stats_cold
SELECT intDiv(number, 1000), number, number, number FROM numbers(5000);

DETACH TABLE rf_stats_cold;
ATTACH TABLE rf_stats_cold;

SELECT 'cold_high_threshold', count(), sum(f.v)
FROM rf_stats_cold AS f INNER JOIN (SELECT toUInt64(100) AS k) AS d ON f.k = d.k
SETTINGS use_statistics = 0, min_marks_per_part_to_load_statistics = 100000, log_comment = 'rf_stats_05876_cold_high_threshold';

SELECT 'cold_zero_threshold', count(), sum(f.v)
FROM rf_stats_cold AS f INNER JOIN (SELECT toUInt64(100) AS k) AS d ON f.k = d.k
SETTINGS use_statistics = 0, min_marks_per_part_to_load_statistics = 0, log_comment = 'rf_stats_05876_cold_zero_threshold';

-- Non-leading PK column `k` of `ORDER BY (a, k)`.
CREATE TABLE rf_stats_comp_pk (p UInt8, a UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY (a, k)
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = 'basic';

INSERT INTO rf_stats_comp_pk
SELECT intDiv(number, 1000), number % 100, number, number FROM numbers(10000);

SELECT 'comp_pk_non_leading', count(), sum(f.v)
FROM rf_stats_comp_pk AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_05876_comp_pk';

-- The primary key drops the whole part before statistics on the non-leading key are loaded.
CREATE TABLE rf_stats_pk_before_stats (a UInt64, k UInt64, v UInt64)
ENGINE = MergeTree ORDER BY (a, k)
SETTINGS index_granularity = 16, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = 'basic', prewarm_statistics_cache = 0;

INSERT INTO rf_stats_pk_before_stats SELECT number, number, number FROM numbers(10000);

DETACH TABLE rf_stats_pk_before_stats;
ATTACH TABLE rf_stats_pk_before_stats;

SELECT 'pk_before_stats', count()
FROM rf_stats_pk_before_stats AS f
INNER JOIN (SELECT toUInt64(999999) AS a, toUInt64(5005) AS k) AS d ON f.a = d.a AND f.k = d.k
SETTINGS use_statistics = 0, min_marks_per_part_to_load_statistics = 0, log_comment = 'rf_stats_05876_pk_before_stats';

-- Row policy disables statistics pruning.
CREATE ROW POLICY rf_stats_policy ON rf_stats_fact FOR SELECT USING p >= 0 TO CURRENT_USER;

SELECT 'row_policy', count(), sum(f.v)
FROM rf_stats_fact AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_05876_row_policy';

DROP ROW POLICY rf_stats_policy ON rf_stats_fact;

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['RuntimeFilterIndexAnalysisReads'] > 0 AS reads_enabled,
    ProfileEvents['RuntimeFilterGranulesConsidered'] > 0 AS considered,
    ProfileEvents['RuntimeFilterGranulesDropped'] > 0 AS dropped
FROM system.query_log
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment LIKE 'rf\_stats\_05876\_%'
ORDER BY log_comment;

-- `exact_on` reads fewer rows than `exact_off`; disjoint drops every granule; refiner on/off match.
SELECT
    'read_rows_checks',
    (SELECT argMax(read_rows, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'rf_stats_05876_exact_on')
        < (SELECT argMax(read_rows, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'rf_stats_05876_exact_off'),
    (SELECT argMax(ProfileEvents['RuntimeFilterGranulesConsidered'] > 0 AND ProfileEvents['RuntimeFilterGranulesDropped'] = ProfileEvents['RuntimeFilterGranulesConsidered'], event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'rf_stats_05876_disjoint_all_pruned'),
    (SELECT argMax(read_rows, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'rf_stats_05876_refiner_on')
        = (SELECT argMax(read_rows, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'rf_stats_05876_refiner_off');

SELECT 'pk_before_stats_no_load',
    (SELECT argMax(ProfileEvents['StatisticsCacheMisses'] = 0, event_time_microseconds) FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = 'rf_stats_05876_pk_before_stats');

DROP TABLE rf_stats_fact, rf_stats_cold, rf_stats_dim, rf_stats_comp_pk, rf_stats_pk_before_stats;
