-- A JOIN on `SimpleAggregateFunction(f, Bool)` keys compares the stored bytes, so the exact-set runtime filter
-- must not normalize every nonzero byte to `true` the way `IN` does.

DROP TABLE IF EXISTS rf_left;
DROP TABLE IF EXISTS rf_right;

CREATE TABLE rf_left (k SimpleAggregateFunction(anyLast, Bool), id UInt8) ENGINE = Memory;
CREATE TABLE rf_right (k SimpleAggregateFunction(anyLast, Bool)) ENGINE = Memory;
INSERT INTO rf_left SELECT toUInt8(number), number FROM numbers(4);
INSERT INTO rf_right SELECT toUInt8(number + 2) FROM numbers(2);

SET enable_analyzer = 1;
SET join_runtime_filter_min_probe_rows = 0,
    join_runtime_filter_from_fixed_hash_table = 0,
    query_plan_convert_join_to_in = 0,
    query_plan_join_swap_table = 'false',
    enable_join_runtime_filters_index_analysis = 0;

SELECT arraySort(groupArray(l.id)) FROM rf_left AS l INNER JOIN rf_right AS r ON l.k = r.k SETTINGS enable_join_runtime_filters = 1;
SELECT arraySort(groupArray(l.id)) FROM rf_left AS l INNER JOIN rf_right AS r ON l.k = r.k SETTINGS enable_join_runtime_filters = 0;

DROP TABLE rf_left;
DROP TABLE rf_right;
