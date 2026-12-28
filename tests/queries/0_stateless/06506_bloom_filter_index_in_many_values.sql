-- With 32 values or more, a granule of the `bloom_filter` index is checked for blocks of 64 values.

DROP TABLE IF EXISTS t_bloom_in_many;

CREATE TABLE t_bloom_in_many (k UInt32, id UInt64, INDEX i id TYPE bloom_filter(0.001) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

INSERT INTO t_bloom_in_many SELECT number, number FROM numbers(6400);

SET force_data_skipping_indices = 'i';

-- One value of the set, at various positions, exists in the table.
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 30, 700, 1000000 + number) FROM numbers(31));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 31, 700, 1000000 + number) FROM numbers(32));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 0, 700, 1000000 + number) FROM numbers(65));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 63, 700, 1000000 + number) FROM numbers(65));
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT if(number = 64, 700, 1000000 + number) FROM numbers(65));
-- No value exists: the index rejects nearly all granules.
SELECT count() FROM t_bloom_in_many WHERE id IN (SELECT 1000000 + number FROM numbers(65));
SELECT sum(length(mark_ranges)) < 10 FROM (SELECT arrayJoin([ranges]) AS mark_ranges
    FROM mergeTreeAnalyzeIndexes(currentDatabase(), t_bloom_in_many, id IN (SELECT 1000000 + number FROM numbers(65))));

DROP TABLE t_bloom_in_many;
