-- The index analysis converts the String elements of IN (subquery) to the type of a float key. With an inexact conversion it skips rows that match.

DROP TABLE IF EXISTS t_order;
DROP TABLE IF EXISTS t_bloom;
DROP TABLE IF EXISTS t_partition;
DROP TABLE IF EXISTS t_many;

CREATE TABLE t_order (f Float64) ENGINE = MergeTree ORDER BY f;
INSERT INTO t_order VALUES (1.6725);
SELECT 'primary key', count() FROM t_order WHERE f IN (SELECT '1.6725') SETTINGS force_primary_key = 1;

CREATE TABLE t_bloom (f Float64, INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom VALUES (1.6725);
SELECT 'bloom_filter', count() FROM t_bloom WHERE f IN (SELECT '1.6725') SETTINGS force_data_skipping_indices = 'idx';

CREATE TABLE t_partition (f Float64) ENGINE = MergeTree PARTITION BY f ORDER BY tuple() SETTINGS allow_floating_point_partition_key = 1;
INSERT INTO t_partition VALUES (1.6725);
SELECT 'partition key', count() FROM t_partition WHERE f IN (SELECT '1.6725');

SELECT 'float set', '1.6725' IN (SELECT toFloat64('1.6725'));

CREATE TABLE t_many (f Float64) ENGINE = MergeTree ORDER BY f SETTINGS index_granularity = 1;
INSERT INTO t_many SELECT reinterpretAsFloat64(cityHash64(number)) AS f FROM numbers(2000) WHERE isFinite(f);
SELECT 'floats found by their own text', count() FROM t_many WHERE f IN (SELECT toString(reinterpretAsFloat64(cityHash64(number))) FROM numbers(2000)) SETTINGS force_primary_key = 1;
SELECT 'floats found by their own text', count() FROM t_many WHERE f IN (SELECT toString(reinterpretAsFloat64(cityHash64(number))) FROM numbers(2000)) SETTINGS force_primary_key = 1, precise_float_parsing = 0;
SELECT 'floats', count() FROM t_many;

DROP TABLE t_order;
DROP TABLE t_bloom;
DROP TABLE t_partition;
DROP TABLE t_many;
