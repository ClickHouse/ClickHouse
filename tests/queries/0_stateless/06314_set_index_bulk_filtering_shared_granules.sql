-- Tags: no-parallel-replicas
-- Random settings limits: compile_expressions=(0, 0)
-- In bulk, a set index granule shared by several primary key ranges is read once, with the same result as per granule.
DROP TABLE IF EXISTS tbulk_shared;
CREATE TABLE tbulk_shared (k UInt64, a UInt32, b UInt64, c UInt64,
    INDEX ia a TYPE set(0) GRANULARITY 64, INDEX ib b TYPE bloom_filter GRANULARITY 1, INDEX ic c TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 1024, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
-- 4 set granules of 65536 values, so each granule read fills a batch. Every granule holds 0 and 131070,
-- so the min/max pre-check prunes nothing, and only the third granule holds `a = 5`.
INSERT INTO tbulk_shared SETTINGS max_insert_threads = 1
SELECT number, if(number = 147456, 5, (number % 65536) * 2), intHash64(number) % 100000, intHash64(number + 1) % 100000 FROM numbers(262144);

SET use_query_condition_cache = 0, max_threads = 1, use_skip_indexes = 1, use_skip_indexes_for_disjunctions = 1, merge_tree_min_rows_for_seek = 0, merge_tree_min_bytes_for_seek = 0;

-- The primary key selects 64 ranges of 2 marks, 16 in each set granule.
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '06314_s1_dr0_b0';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '06314_s1_dr0_b1';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '06314_s1_dr1_b0';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '06314_s1_dr1_b1';

-- The set leaf is a conjunct with an `OR`.
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 AND (b = 7 OR c = 9) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '06314_s2_dr0_b0';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '06314_s2_dr0_b1';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '06314_s2_dr1_b0';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND a = 5 AND (b = 7 OR c = 9) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '06314_s2_dr1_b1';

-- The set leaf is inside the `OR`, so only its partial disjunction results prune.
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND (a = 200000 OR b = 7) SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND (a = 200000 OR b = 7) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '06314_s3_dr0_b0';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND (a = 200000 OR b = 7) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '06314_s3_dr0_b1';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND (a = 200000 OR b = 7) SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '06314_s3_dr1_b0';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND (a = 200000 OR b = 7) SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '06314_s3_dr1_b1';
SELECT count() FROM tbulk_shared WHERE k IN (SELECT number * 4096 FROM numbers(64)) AND (a = 200000 OR b = 7) SETTINGS use_skip_indexes_for_disjunctions = 0, log_comment = '06314_s3nodisj';

-- The set index has the same column as a finer index, so a set granule that can match must not undo what the finer index excludes.
DROP TABLE IF EXISTS tbulk_shared_fine;
CREATE TABLE tbulk_shared_fine (k UInt64, a UInt32, b UInt64,
    INDEX ia_fine a TYPE minmax GRANULARITY 1, INDEX ia a TYPE set(0) GRANULARITY 64, INDEX ib b TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;
INSERT INTO tbulk_shared_fine SETTINGS max_insert_threads = 1 SELECT number, number, number + 1000 FROM numbers(1024);
SELECT count() FROM tbulk_shared_fine WHERE a = 100 OR b = 7 SETTINGS use_skip_indexes = 0;
SELECT count() FROM tbulk_shared_fine WHERE a = 100 OR b = 7 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 0, log_comment = '06314_f_dr0_b0';
SELECT count() FROM tbulk_shared_fine WHERE a = 100 OR b = 7 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 0, log_comment = '06314_f_dr0_b1';
SELECT count() FROM tbulk_shared_fine WHERE a = 100 OR b = 7 SETTINGS secondary_indices_enable_bulk_filtering = 0, use_skip_indexes_on_data_read = 1, log_comment = '06314_f_dr1_b0';
SELECT count() FROM tbulk_shared_fine WHERE a = 100 OR b = 7 SETTINGS secondary_indices_enable_bulk_filtering = 1, use_skip_indexes_on_data_read = 1, log_comment = '06314_f_dr1_b1';

SYSTEM FLUSH LOGS query_log;

-- Per query and path: whether each shared granule was evaluated once, and whether bulk selected the same marks.
-- In s3 bulk can select fewer marks: it excludes every mark of a granule, per granule only the first one in each range (#142058).
SELECT q, dr,
    maxIf(fe, bulk = 0) - maxIf(fe, bulk = 1) >= 100 AS read_once,
    if(q = 's3', maxIf(sm, bulk = 0) >= maxIf(sm, bulk = 1), maxIf(sm, bulk = 0) = maxIf(sm, bulk = 1)) AS same_marks
FROM
(
    SELECT
        extract(log_comment, '^06314_(s[0-9])_') AS q,
        toUInt8(extract(log_comment, '_dr([01])_')) AS dr,
        toUInt8(extract(log_comment, '_b([01])$')) AS bulk,
        ProfileEvents['FunctionExecute'] AS fe,
        ProfileEvents['SelectedMarks'] AS sm
    FROM system.query_log
    WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND match(log_comment, '^06314_s[0-9]_dr[01]_b[01]$')
)
GROUP BY q, dr
ORDER BY q, dr;

-- The partial disjunction results of the set index prune all marks of a granule (4 marks are left of 127, and would be 62 with the first marks only).
SELECT maxIf(ProfileEvents['SelectedMarks'], log_comment = '06314_s3nodisj') > 10 * maxIf(ProfileEvents['SelectedMarks'], log_comment LIKE '06314_s3_dr%_b1')
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND log_comment LIKE '06314_s3%';

-- The finer index leaves only the mark of `a = 100`.
SELECT log_comment, ProfileEvents['SelectedMarks']
FROM system.query_log
WHERE type = 'QueryFinish' AND current_database = currentDatabase() AND event_date >= yesterday() AND log_comment LIKE '06314_f_dr%_b1'
ORDER BY log_comment;

DROP TABLE tbulk_shared;
DROP TABLE tbulk_shared_fine;
