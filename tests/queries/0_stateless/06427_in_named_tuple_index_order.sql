SET rewrite_in_to_join = 0, enable_named_columns_in_function_tuple = 1, use_query_condition_cache = 0, use_primary_key = 1, use_skip_indexes = 1;

DROP TABLE IF EXISTS t_named_pk;
DROP TABLE IF EXISTS t_named_bf;

CREATE TABLE t_named_pk (a UInt16, b UInt16) ENGINE = MergeTree ORDER BY (a, b) SETTINGS index_granularity = 1;
CREATE TABLE t_named_bf (a UInt16, b UInt16, INDEX bf b TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_named_pk VALUES (0, 0), (0, 1), (0, 2), (0, 3);
INSERT INTO t_named_bf SELECT * FROM t_named_pk;

-- The cast to the set key matches by name, so (a, b) = (0, 1) matches (b, a) = (1, 0).
SELECT 'pk reordered', a, b FROM t_named_pk WHERE tuple(a, b) IN (SELECT CAST((1, 0), 'Tuple(b UInt16, a UInt32)'));
SELECT 'bloom reordered', a, b FROM t_named_bf WHERE tuple(a, b) IN (SELECT CAST((1, 0), 'Tuple(b UInt16, a UInt32)'));

-- Matching field order still permits pruning.
SELECT 'pk ordered', a, b FROM t_named_pk WHERE tuple(a, b) IN (SELECT CAST((0, 1), 'Tuple(a UInt32, b UInt16)')) SETTINGS force_primary_key = 1;
SELECT 'bloom ordered', a, b FROM t_named_bf WHERE tuple(a, b) IN (SELECT CAST((0, 1), 'Tuple(a UInt32, b UInt16)')) SETTINGS force_data_skipping_indices = 'bf';

DROP TABLE t_named_pk;
DROP TABLE t_named_bf;
