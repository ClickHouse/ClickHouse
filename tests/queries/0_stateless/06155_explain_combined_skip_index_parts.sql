DROP TABLE IF EXISTS combined_skip_index_explain;
CREATE TABLE combined_skip_index_explain
(
    k UInt64,
    a UInt64,
    b UInt64,
    INDEX ia a TYPE minmax GRANULARITY 1,
    INDEX ib b TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree PARTITION BY intDiv(k, 64) ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi',
    add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';

INSERT INTO combined_skip_index_explain SELECT number, number, number FROM numbers(128);

SET explain_query_plan_default = 'legacy',
    use_skip_indexes_for_disjunctions = 1,
    use_skip_indexes_on_data_read = 0,
    use_query_condition_cache = 0,
    use_statistics_for_part_pruning = 0,
    optimize_use_implicit_projections = 0,
    optimize_use_projections = 0;

SELECT extractGroups(arrayStringConcat(groupArray(explain), '\n'),
    '(?s)Name: <Combined skip indexes>.*?Parts: ([0-9]+/[0-9]+).*?Granules: ([0-9]+/[0-9]+)')
FROM (EXPLAIN indexes = 1
    SELECT sum(k) FROM combined_skip_index_explain WHERE a = 1000 OR b = 1000);

SELECT extractGroups(arrayStringConcat(groupArray(explain), '\n'),
    '(?s)Name: <Combined skip indexes>.*?Parts: ([0-9]+/[0-9]+).*?Granules: ([0-9]+/[0-9]+)')
FROM (EXPLAIN indexes = 1
    SELECT sum(k) FROM combined_skip_index_explain WHERE a = 5 OR b = 6);

DROP TABLE combined_skip_index_explain;
