-- JOIN runtime filter read-time part pruning using column statistics: key types.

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

DROP TABLE IF EXISTS rf_stats_dim, rf_stats_nullable, rf_stats_cast_float, rf_stats_deprecated_minmax;

CREATE TABLE rf_stats_dim (k UInt64, tag String) ENGINE = MergeTree ORDER BY k;
INSERT INTO rf_stats_dim SELECT number, if(number >= 5000 AND number < 5050, 'hot', 'cold') FROM numbers(10000);

-- Nullable keys: the all-NULL part is pruned.
CREATE TABLE rf_stats_nullable (p UInt8, id UInt64, kn Nullable(UInt64), ks Nullable(String), v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';

INSERT INTO rf_stats_nullable SELECT 0, number, NULL, NULL, number FROM numbers(1000);
INSERT INTO rf_stats_nullable SELECT 1, number + 1000, number + 1000, concat('s', toString(number + 1000)), number FROM numbers(1000);
INSERT INTO rf_stats_nullable SELECT 2, number + 2000, if(number % 2 = 0, NULL, number + 5000), if(number % 2 = 0, NULL, concat('s', toString(number + 5000))), number FROM numbers(1000);

SELECT 'nullable_num_on', count(), sum(f.v)
FROM rf_stats_nullable AS f INNER JOIN rf_stats_dim AS d ON f.kn = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_06564_nullable_num';

SELECT 'nullable_num_off', count(), sum(f.v)
FROM rf_stats_nullable AS f INNER JOIN rf_stats_dim AS d ON f.kn = d.k
WHERE d.tag = 'hot'
SETTINGS use_statistics_for_part_pruning = 0;

SELECT 'nullable_str_on', count(), sum(f.v)
FROM rf_stats_nullable AS f INNER JOIN (SELECT concat('s', toString(k)) AS ks FROM rf_stats_dim WHERE tag = 'hot') AS d ON f.ks = d.ks
SETTINGS log_comment = 'rf_stats_06564_nullable_str';

SELECT 'nullable_str_off', count(), sum(f.v)
FROM rf_stats_nullable AS f INNER JOIN (SELECT concat('s', toString(k)) AS ks FROM rf_stats_dim WHERE tag = 'hot') AS d ON f.ks = d.ks
SETTINGS use_statistics_for_part_pruning = 0;

-- `UInt32`/`UInt64` cast, and `Float64` with `NaN` and signed zero.
CREATE TABLE rf_stats_cast_float (p UInt8, id UInt64, k32 UInt32, kf Float64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'basic';

INSERT INTO rf_stats_cast_float SELECT 0, number, number, if(number = 0, nan, if(number = 1, -0.0, toFloat64(number))), number FROM numbers(1000);
INSERT INTO rf_stats_cast_float SELECT 1, number + 5000, number + 5000, if(number = 0, nan, toFloat64(number + 5000)), number FROM numbers(1000);

SELECT 'cast_u32_u64', count(), sum(f.v)
FROM rf_stats_cast_float AS f INNER JOIN rf_stats_dim AS d ON f.k32 = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_06564_cast_u32';

SELECT 'float_nan_zero_parity',
    (SELECT count() FROM rf_stats_cast_float AS f INNER JOIN (SELECT arrayJoin([0.0, 5005.0, nan]) AS kf) AS d ON f.kf = d.kf SETTINGS use_statistics_for_part_pruning = 1) =
    (SELECT count() FROM rf_stats_cast_float AS f INNER JOIN (SELECT arrayJoin([0.0, 5005.0, nan]) AS kf) AS d ON f.kf = d.kf SETTINGS use_statistics_for_part_pruning = 0);

-- Deprecated `minmax` statistics also prune parts.
CREATE TABLE rf_stats_deprecated_minmax (p UInt8, id UInt64, k UInt64, v UInt64)
ENGINE = MergeTree PARTITION BY p ORDER BY id
SETTINGS index_granularity = 16, auto_statistics_types = 'minmax';

INSERT INTO rf_stats_deprecated_minmax SELECT intDiv(number, 1000), number, number, number FROM numbers(10000);

SELECT 'deprecated_minmax', count(), sum(f.v)
FROM rf_stats_deprecated_minmax AS f INNER JOIN rf_stats_dim AS d ON f.k = d.k
WHERE d.tag = 'hot'
SETTINGS log_comment = 'rf_stats_06564_deprecated_minmax';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['RuntimeFilterIndexAnalysisReads'] > 0 AS reads_enabled,
    ProfileEvents['RuntimeFilterGranulesConsidered'] > 0 AS considered,
    ProfileEvents['RuntimeFilterGranulesDropped'] > 0 AS dropped
FROM system.query_log
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment LIKE 'rf\_stats\_06564\_%'
ORDER BY log_comment;

DROP TABLE rf_stats_dim, rf_stats_nullable, rf_stats_cast_float, rf_stats_deprecated_minmax;
