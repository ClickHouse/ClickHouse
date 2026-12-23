-- Tags: no-fasttest
-- PromQL requires ANTLR4.

SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
SET max_block_size = 1;

CREATE TABLE ts_sparse_cursor ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts_sparse_cursor (metric_name, tags, samples) VALUES
    ('m', {'id':'a'}, [(100,1.), (104,2.), (107,3.)]),
    ('m', {'id':'b'}, [(100,0.), (101,1.), (102,2.), (103,3.), (104,4.), (105,5.), (106,6.), (107,7.), (108,8.)]),
    ('m', {'id':'c'}, [(103,13.), (105,15.)]),
    ('m', {'id':'d'}, [(102,22.), (106,26.), (108,28.)]);

-- Cache two disjoint ranges so that filling the gap reads each sparse row twice.
SELECT count() FROM prometheusQueryRange(ts_sparse_cursor, 'sum_over_time(m[1s])', 100, 102, 1);
SELECT count() FROM prometheusQueryRange(ts_sparse_cursor, 'sum_over_time(m[1s])', 106, 108, 1);

-- Filling the gap adds label set `c` and makes `b` dense. The remaining rows stay sparse.
SELECT tags['id'], _rollup_grid
FROM prometheusQueryRange(ts_sparse_cursor, 'sum_over_time(m[1s])', 100, 108, 1)
ORDER BY tags;

SELECT tags['id'], arrayMap(p -> toUInt32(p.1), samples)
FROM prometheusQueryRange(ts_sparse_cursor, 'sum_over_time(m[1s])', 100, 108, 1)
ORDER BY tags;

DROP TABLE ts_sparse_cursor;
