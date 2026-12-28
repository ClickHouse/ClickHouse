-- With 32 values or more, a granule of the `bloom_filter` index is checked for the first 4 values one by one, then for blocks
-- of 64 values.

DROP TABLE IF EXISTS t_bloom_in_many;

CREATE TABLE t_bloom_in_many (k UInt32, id UInt64, INDEX i id TYPE bloom_filter(0.001) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 64, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_bloom_in_many SELECT number, sipHash64(number) FROM numbers(6400);

SET force_data_skipping_indices = 'i';

-- One value of the set, at various positions, exists in the table.
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 30, sipHash64(toUInt64(700)), number) FROM numbers(31));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 31, sipHash64(toUInt64(700)), number) FROM numbers(32));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 3, sipHash64(toUInt64(700)), number) FROM numbers(69));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 4, sipHash64(toUInt64(700)), number) FROM numbers(69));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 67, sipHash64(toUInt64(700)), number) FROM numbers(69));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 68, sipHash64(toUInt64(700)), number) FROM numbers(69));

-- No value exists: the index rejects nearly all of the 100 granules.
SELECT sum(range.2 - range.1) < 30
FROM (SELECT arrayJoin(ranges) AS range FROM mergeTreeAnalyzeIndexes(currentDatabase(), t_bloom_in_many, id IN (SELECT number FROM numbers(65))));

DROP TABLE t_bloom_in_many;
