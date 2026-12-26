-- `toString` of a string returns its argument as it is. The analysis of indexes looks through it, like through
-- `ifNull` of a value that cannot be NULL, but the query itself is not changed: removing it there would make
-- different expressions equal, and a key that contains the same `toString` would not match the filter anymore.

DROP TABLE IF EXISTS t_to_string_key;
CREATE TABLE t_to_string_key (s String, ls LowCardinality(String), ns Nullable(String), n UInt64)
ENGINE = MergeTree ORDER BY (s, n) SETTINGS index_granularity = 10, allow_nullable_key = 1;
INSERT INTO t_to_string_key SELECT toString(number % 10), toString(number % 4), toString(number % 5), number FROM numbers(1000);

SELECT 'The primary key is used through toString and ifNull';
SELECT count() FROM t_to_string_key WHERE toString(s) = '3' SETTINGS force_primary_key = 1;
SELECT count() FROM t_to_string_key WHERE ifNull(toString(s), '') = '3' SETTINGS force_primary_key = 1;
SELECT count() FROM t_to_string_key WHERE ifNull(toString(s) IN ('3', '4'), 0) SETTINGS force_primary_key = 1;
SELECT count() FROM t_to_string_key WHERE toString(toString(s)) = '3' SETTINGS force_primary_key = 1;

SELECT 'The conversions remain in the query';
SELECT countIf(explain LIKE '%function_name: toString,%')
FROM (EXPLAIN QUERY TREE SELECT toString(s), toString(ls), toString(ns) FROM t_to_string_key);
SELECT toString(s), toTypeName(toString(s)), toTypeName(toString(ls)), toTypeName(toString(ns)) FROM t_to_string_key ORDER BY n LIMIT 1;

DROP TABLE t_to_string_key;

SELECT 'A key that contains toString';
DROP TABLE IF EXISTS t_to_string_hash_key;
CREATE TABLE t_to_string_hash_key (s String)
ENGINE = MergeTree ORDER BY sipHash64(toString(s)) PARTITION BY sipHash64(toString(s)) % 4;
INSERT INTO t_to_string_hash_key SELECT toString(number) FROM numbers(100);
SELECT count() FROM t_to_string_hash_key WHERE sipHash64(toString(s)) = sipHash64('3') SETTINGS force_primary_key = 1;
SELECT count() FROM t_to_string_hash_key WHERE sipHash64(toString(s)) % 4 = sipHash64('3') % 4 SETTINGS force_index_by_date = 1;
DROP TABLE t_to_string_hash_key;

SELECT 'A key without toString and a filter with it';
DROP TABLE IF EXISTS t_hash_key;
CREATE TABLE t_hash_key (s String, ls LowCardinality(String))
ENGINE = MergeTree ORDER BY sipHash64(s) PARTITION BY sipHash64(ls) % 4 SETTINGS index_granularity = 10;
INSERT INTO t_hash_key SELECT toString(number), toString(number) FROM numbers(100);
SELECT count() FROM t_hash_key WHERE sipHash64(toString(s)) = sipHash64('3') SETTINGS force_primary_key = 1;
SELECT count() FROM t_hash_key WHERE sipHash64(ifNull(toString(s), '')) = sipHash64('3') SETTINGS force_primary_key = 1;
SELECT count() FROM t_hash_key WHERE sipHash64(toString(ls)) % 4 = sipHash64('3') % 4 AND ls = '3' SETTINGS force_index_by_date = 1;
SELECT count() FROM t_hash_key WHERE sipHash64(toString(s)) = sipHash64('3') SETTINGS force_primary_key = 1, allow_key_condition_coalesce_rewrite = 0; -- { serverError INDEX_NOT_USED }
DROP TABLE t_hash_key;

SELECT 'Expansions of arrayJoin with and without toString are different';
SELECT count() FROM values('s String', 'a') WHERE arrayJoin([s, 'b']) != '' AND arrayJoin([toString(s), 'b']) != '';
SELECT arrayJoin([s, 'b']) AS x, arrayJoin([toString(s), 'b']) AS y FROM values('s String', 'a') ORDER BY x, y;
