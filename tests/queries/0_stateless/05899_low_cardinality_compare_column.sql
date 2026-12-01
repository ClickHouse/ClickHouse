-- `LowCardinality` columns compare each dictionary entry once when a block has at least as many rows as entries,
-- and row by row otherwise. Both serve the `GROUP BY` top-K heap and the `ORDER BY ... LIMIT` threshold filter.
-- Each line compares with the same query without batch comparisons of `LowCardinality`: `HAVING` keeps the heap out,
-- `CAST` removes `LowCardinality`.

SET serialize_query_plan = 0, max_rows_to_group_by = 0, query_plan_max_limit_for_top_k_optimization = 1000;
-- CI may disable the `GROUP BY` top-K heap, whose skipped rows are counted below.
SET enable_group_by_top_k_optimization = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
-- The `ORDER BY ... LIMIT` threshold filter runs for a limit of at least 1500 without a dynamic filter.
SET use_top_k_dynamic_filtering = 0;

-- 100 values and the default per 1000-row block: the dictionary is compared.
CREATE VIEW v_str AS SELECT number AS n, toLowCardinality(concat(if(cityHash64(number) % 2 = 0, 'Key', 'key'), toString(cityHash64(number) % 100))) AS k FROM numbers(100000);
CREATE VIEW v_null AS SELECT number AS n, toLowCardinality(if(number % 97 = 0, NULL, concat(if(cityHash64(number) % 2 = 0, 'Key', 'key'), toString(cityHash64(number) % 100)))) AS k FROM numbers(100000);
-- The first 50 blocks are NULL only.
CREATE VIEW v_null_first AS SELECT number AS n, toLowCardinality(if(number < 50000, NULL, toString(cityHash64(number) % 100))) AS k FROM numbers(100000);
CREATE VIEW v_uint AS SELECT number AS n, toLowCardinality(toUInt32(cityHash64(number) % 100)) AS k FROM numbers(100000);
CREATE VIEW v_fixed AS SELECT number AS n, toLowCardinality(toFixedString(toString(cityHash64(number) % 1000), 4)) AS k FROM numbers(100000);
CREATE VIEW v_float AS SELECT number AS n, toLowCardinality([nan, -0., 0., 1.5, -2.25, inf, -inf][number % 7 + 1]) AS k FROM numbers(21000);
-- More than 255 entries (UInt16 indexes), still fewer than the rows of a block.
CREATE VIEW v_wide AS SELECT number AS n, toLowCardinality(toString(cityHash64(number) % 5000)) AS k FROM numbers(100000);
-- More entries than rows: compared row by row.
CREATE VIEW v_unique AS SELECT number AS n, toLowCardinality(toString(number)) AS k FROM numbers(100000);
-- More than 65535 entries (UInt32 indexes) in one 140000-row block.
CREATE VIEW v_huge AS SELECT number AS n, toLowCardinality(toString(number % 70000)) AS k FROM numbers(140000);

SELECT 'GROUP BY top-K heap';

SELECT (SELECT groupArray((k, c, s)) FROM (SELECT k, count() AS c, sum(n) AS s FROM v_str GROUP BY k ORDER BY k LIMIT 10))
     = (SELECT groupArray((k, c, s)) FROM (SELECT k, count() AS c, sum(n) AS s FROM v_str GROUP BY k HAVING c > 0 ORDER BY k LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_str GROUP BY k ORDER BY k DESC LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_str GROUP BY k HAVING c > 0 ORDER BY k DESC LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_str GROUP BY k ORDER BY k LIMIT 5 OFFSET 3))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_str GROUP BY k HAVING c > 0 ORDER BY k LIMIT 5 OFFSET 3))
SETTINGS max_threads = 4, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null GROUP BY k ORDER BY k NULLS FIRST LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null GROUP BY k HAVING c > 0 ORDER BY k NULLS FIRST LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null GROUP BY k ORDER BY k DESC NULLS LAST LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null GROUP BY k HAVING c > 0 ORDER BY k DESC NULLS LAST LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null_first GROUP BY k ORDER BY k NULLS LAST LIMIT 1))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null_first GROUP BY k HAVING c > 0 ORDER BY k NULLS LAST LIMIT 1))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null_first GROUP BY k ORDER BY k NULLS FIRST LIMIT 1))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_null_first GROUP BY k HAVING c > 0 ORDER BY k NULLS FIRST LIMIT 1))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_uint GROUP BY k ORDER BY k DESC LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_uint GROUP BY k HAVING c > 0 ORDER BY k DESC LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_fixed GROUP BY k ORDER BY k LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_fixed GROUP BY k HAVING c > 0 ORDER BY k LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
-- `-0` and `0` are equal: the arrays are sorted, and the limits keep both or neither.
SELECT (SELECT arraySort(groupArray((toString(k), c))) FROM (SELECT k, count() AS c FROM v_float GROUP BY k ORDER BY k LIMIT 4))
     = (SELECT arraySort(groupArray((toString(k), c))) FROM (SELECT k, count() AS c FROM v_float GROUP BY k HAVING c > 0 ORDER BY k LIMIT 4))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT arraySort(groupArray((toString(k), c))) FROM (SELECT k, count() AS c FROM v_float GROUP BY k ORDER BY k DESC NULLS FIRST LIMIT 5))
     = (SELECT arraySort(groupArray((toString(k), c))) FROM (SELECT k, count() AS c FROM v_float GROUP BY k HAVING c > 0 ORDER BY k DESC NULLS FIRST LIMIT 5))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_wide GROUP BY k ORDER BY k DESC LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_wide GROUP BY k HAVING c > 0 ORDER BY k DESC LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_unique GROUP BY k ORDER BY k LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_unique GROUP BY k HAVING c > 0 ORDER BY k LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;
SELECT (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_huge GROUP BY k ORDER BY k DESC LIMIT 10))
     = (SELECT groupArray((k, c)) FROM (SELECT k, count() AS c FROM v_huge GROUP BY k HAVING c > 0 ORDER BY k DESC LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 140000;
-- Two `LowCardinality` keys packed into one fixed-size key.
SELECT (SELECT groupArray((a, b, c)) FROM (SELECT toLowCardinality(toUInt32(number % 300)) AS a, toLowCardinality(toUInt32(number % 7)) AS b, count() AS c FROM numbers(100000) GROUP BY a, b ORDER BY a DESC, b LIMIT 10))
     = (SELECT groupArray((a, b, c)) FROM (SELECT toLowCardinality(toUInt32(number % 300)) AS a, toLowCardinality(toUInt32(number % 7)) AS b, count() AS c FROM numbers(100000) GROUP BY a, b HAVING c > 0 ORDER BY a DESC, b LIMIT 10))
SETTINGS max_threads = 1, max_block_size = 1000;

-- The heap skips rows.
SELECT k, count() FROM v_str GROUP BY k ORDER BY k LIMIT 10 SETTINGS max_threads = 1, max_block_size = 1000, log_comment = '05899_heap' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['AggregationTopKRowsSkipped'] > 0 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05899_heap' AND type = 'QueryFinish';

SELECT 'ORDER BY ... LIMIT';

SELECT (SELECT arraySort(groupArray(CAST(k AS String))) FROM (SELECT k FROM v_str ORDER BY k LIMIT 1500))
     = (SELECT arraySort(groupArray(k)) FROM (SELECT CAST(k AS String) AS k FROM v_str ORDER BY k LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray(CAST(k AS String))) FROM (SELECT k FROM v_str ORDER BY k DESC LIMIT 1500))
     = (SELECT arraySort(groupArray(k)) FROM (SELECT CAST(k AS String) AS k FROM v_str ORDER BY k DESC LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS String), n))) FROM (SELECT k, n FROM v_str ORDER BY k, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS String) AS k, n FROM v_str ORDER BY k, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS String), n))) FROM (SELECT k, n FROM v_str ORDER BY k DESC, n DESC LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS String) AS k, n FROM v_str ORDER BY k DESC, n DESC LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
-- 1% of the rows have `r = 0`: the limit ends among the rows tied with the threshold on `r`.
SELECT (SELECT arraySort(groupArray((r, CAST(k AS String)))) FROM (SELECT toUInt8(n % 100 != 0) AS r, k FROM v_str ORDER BY r, k LIMIT 1500))
     = (SELECT arraySort(groupArray((r, k))) FROM (SELECT toUInt8(n % 100 != 0) AS r, CAST(k AS String) AS k FROM v_str ORDER BY r, k LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((r, CAST(k AS String)))) FROM (SELECT toUInt8(n % 100 != 0) AS r, k FROM v_str ORDER BY r DESC, k DESC LIMIT 1500))
     = (SELECT arraySort(groupArray((r, k))) FROM (SELECT toUInt8(n % 100 != 0) AS r, CAST(k AS String) AS k FROM v_str ORDER BY r DESC, k DESC LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS Nullable(String)), n))) FROM (SELECT k, n FROM v_null ORDER BY k NULLS FIRST, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS Nullable(String)) AS k, n FROM v_null ORDER BY k NULLS FIRST, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS Nullable(String)), n))) FROM (SELECT k, n FROM v_null ORDER BY k DESC NULLS LAST, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS Nullable(String)) AS k, n FROM v_null ORDER BY k DESC NULLS LAST, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS UInt32), n))) FROM (SELECT k, n FROM v_uint ORDER BY k DESC, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS UInt32) AS k, n FROM v_uint ORDER BY k DESC, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS FixedString(4)), n))) FROM (SELECT k, n FROM v_fixed ORDER BY k, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS FixedString(4)) AS k, n FROM v_fixed ORDER BY k, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
-- The limit ends among the equal `-0` and `0` rows.
SELECT (SELECT arraySort(groupArray((toString(k), n))) FROM (SELECT k, n FROM v_float ORDER BY k, n LIMIT 9000))
     = (SELECT arraySort(groupArray((toString(k), n))) FROM (SELECT CAST(k AS Float64) AS k, n FROM v_float ORDER BY k, n LIMIT 9000))
SETTINGS max_threads = 1, max_block_size = 10500;
SELECT (SELECT arraySort(groupArray((toString(k), n))) FROM (SELECT k, n FROM v_float ORDER BY k DESC, n LIMIT 9000))
     = (SELECT arraySort(groupArray((toString(k), n))) FROM (SELECT CAST(k AS Float64) AS k, n FROM v_float ORDER BY k DESC, n LIMIT 9000))
SETTINGS max_threads = 1, max_block_size = 10500;
SELECT (SELECT arraySort(groupArray((toString(k), n))) FROM (SELECT k, n FROM v_float ORDER BY k NULLS FIRST, n LIMIT 9000))
     = (SELECT arraySort(groupArray((toString(k), n))) FROM (SELECT CAST(k AS Float64) AS k, n FROM v_float ORDER BY k NULLS FIRST, n LIMIT 9000))
SETTINGS max_threads = 1, max_block_size = 10500;
SELECT (SELECT arraySort(groupArray((CAST(k AS String), n))) FROM (SELECT k, n FROM v_wide ORDER BY k DESC, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS String) AS k, n FROM v_wide ORDER BY k DESC, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;
SELECT (SELECT arraySort(groupArray((CAST(k AS String), n))) FROM (SELECT k, n FROM v_unique ORDER BY k, n LIMIT 1500))
     = (SELECT arraySort(groupArray((k, n))) FROM (SELECT CAST(k AS String) AS k, n FROM v_unique ORDER BY k, n LIMIT 1500))
SETTINGS max_threads = 1, max_block_size = 3000;

DROP VIEW v_str;
DROP VIEW v_null;
DROP VIEW v_null_first;
DROP VIEW v_uint;
DROP VIEW v_fixed;
DROP VIEW v_float;
DROP VIEW v_wide;
DROP VIEW v_unique;
DROP VIEW v_huge;
