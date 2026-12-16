-- Tags: no-parallel, no-fasttest
-- Tag no-parallel: toggles a server-global failpoint.
-- Tag no-fasttest: tests that enable a failpoint run alone, so they are kept out of the fast test

-- A merge loads from the merged parts only the statistics of the columns it builds statistics for, not those of the
-- columns that exclude_materialize_statistics_on_merge excludes. The merged parts have statistics only for the excluded
-- column `b`, and the failpoint makes every load of a statistics file fail, so the merge succeeds only if it does not
-- load them. It builds the statistics of `a` from the data.
--
-- The statistics of a part with full storage are in one archive and those of a packed part are separate files, and the
-- merge looks up what to load differently for the two, so both are tested.
SET allow_statistics = 1;

SYSTEM DISABLE FAILPOINT merge_tree_load_statistics_throw;
DROP TABLE IF EXISTS tab_full;
DROP TABLE IF EXISTS tab_packed;

CREATE TABLE tab_full (k UInt64, a UInt64 STATISTICS(tdigest), b UInt64 STATISTICS(tdigest))
ENGINE = MergeTree ORDER BY k
SETTINGS
    auto_statistics_types = '',
    enable_block_number_column = 0,
    enable_block_offset_column = 0,
    min_bytes_for_full_part_storage = 0,
    exclude_materialize_statistics_on_merge = 'b';

CREATE TABLE tab_packed (k UInt64, a UInt64 STATISTICS(tdigest), b UInt64 STATISTICS(tdigest))
ENGINE = MergeTree ORDER BY k
SETTINGS
    auto_statistics_types = '',
    enable_block_number_column = 0,
    enable_block_offset_column = 0,
    min_bytes_for_full_part_storage = '1G',
    exclude_materialize_statistics_on_merge = 'b';

SYSTEM STOP MERGES tab_full;
SYSTEM STOP MERGES tab_packed;

INSERT INTO tab_full SELECT number, number, number FROM numbers(100)
SETTINGS materialize_statistics_on_insert = 1, exclude_materialize_statistics_on_insert = 'a';
INSERT INTO tab_full SELECT number + 100, number, number FROM numbers(100)
SETTINGS materialize_statistics_on_insert = 1, exclude_materialize_statistics_on_insert = 'a';
INSERT INTO tab_packed SELECT number, number, number FROM numbers(100)
SETTINGS materialize_statistics_on_insert = 1, exclude_materialize_statistics_on_insert = 'a';
INSERT INTO tab_packed SELECT number + 100, number, number FROM numbers(100)
SETTINGS materialize_statistics_on_insert = 1, exclude_materialize_statistics_on_insert = 'a';

SELECT 'Before the merge, the parts have statistics only for b';
SELECT table, column, groupUniqArray(statistics != []) AS has_stats
FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('tab_full', 'tab_packed') AND active
GROUP BY table, column
ORDER BY table, column;

SYSTEM START MERGES tab_full;
SYSTEM START MERGES tab_packed;

SYSTEM ENABLE FAILPOINT merge_tree_load_statistics_throw;
OPTIMIZE TABLE tab_full FINAL;
OPTIMIZE TABLE tab_packed FINAL;
SYSTEM DISABLE FAILPOINT merge_tree_load_statistics_throw;

SELECT 'After the merge, the part has statistics for a and none for b';
SELECT table, count() AS parts
FROM system.parts
WHERE database = currentDatabase() AND table IN ('tab_full', 'tab_packed') AND active
GROUP BY table
ORDER BY table;
SELECT table, column, statistics != [] AS has_stats
FROM system.parts_columns
WHERE database = currentDatabase() AND table IN ('tab_full', 'tab_packed') AND active
ORDER BY table, column;

DROP TABLE tab_full;
DROP TABLE tab_packed;
