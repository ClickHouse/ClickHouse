-- The adaptive build of the sets of `IN`: each case reaches one form of the keys, or one path of the build or
-- of the lookups, and gets the result of the ordinary build. The streams hold the chunks of a subquery while its
-- keys take at most 1 MiB, and one thread then fills a small set. The keys of a larger subquery go through the
-- streams, which buffer their fingerprints for the build of the form.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

-- The size of the chunks decides how many streams get the keys of a subquery, and so how many sets count
-- as built in parallel at the end.
SET max_block_size = 65409;

-- A small set of sparse numbers, the key 0 among them, takes one hash table.
SELECT 'small numbers', count() FROM numbers(1100000) WHERE number IN (SELECT number * 1003 FROM numbers(1000));

-- Dense numbers take a bitmap. The probes lie below, inside and above its range.
SELECT 'small dense', count(), min(number), max(number) FROM numbers(5000) WHERE number IN (SELECT 1000 + number * 3 FROM numbers(1000));

-- Strings of up to 15 bytes, and longer strings, whose tags fill a filter.
SELECT 'small strings', count() FROM numbers(4000)
WHERE if(number % 2 = 0, toString(number), concat('a_long_common_prefix_', toString(number)))
    IN (SELECT if(number % 2 = 0, toString(number), concat('a_long_common_prefix_', toString(number))) FROM numbers(1000));

-- A `FixedString` key of 20 bytes, which its fingerprint packs into 32 bytes, and a key of a number and a
-- string, whose fingerprint is a hash of the row.
SELECT 'small fixed string', count() FROM numbers(4000) WHERE toFixedString(toString(number), 20) IN (SELECT toFixedString(toString(number * 3), 20) FROM numbers(1000));
SELECT 'small row hashes', count() FROM numbers(4000) WHERE (number, toString(number)) IN (SELECT number * 3, toString(number * 3) FROM numbers(1000));

-- The table of a small set gets extra cells only while it stays within `max_bytes_in_set`, which the ordinary
-- build of these keys meets as well.
SELECT 'small within the byte limit', count() FROM numbers(10000)
WHERE concat('a_long_common_prefix_', toString(number)) IN (SELECT concat('a_long_common_prefix_', toString(number)) FROM numbers(8192))
SETTINGS max_bytes_in_set = 700000;

-- Rows without a key leave the empty table of the set, whose size counts against the limit. A subquery without
-- rows checks nothing.
SELECT 'small null keys', count() FROM numbers(10) WHERE number IN (SELECT CAST(NULL, 'Nullable(UInt64)') FROM numbers(10))
SETTINGS max_bytes_in_set = 1; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT 'small empty', count() FROM numbers(10) WHERE number IN (SELECT number FROM numbers(10) WHERE number > 100) SETTINGS max_bytes_in_set = 1;

-- The subqueries below route their keys. Dense numbers take a bitmap.
SELECT 'dense', count(), min(number), max(number) FROM numbers(400000) WHERE number IN (SELECT 1000 + number * 2 FROM numbers(150000));

-- The largest key arrives first, so the filter of repeats compares it with another key that it makes up.
SELECT 'largest key first', count() FROM numbers(10) WHERE number IN (SELECT 18446744073709551615 - number FROM numbers(300000));

-- The keys of one thread are not counted as built in parallel.
SELECT 'routed by one thread', count() FROM numbers(10) WHERE number IN (SELECT intHash64(number) FROM numbers(300000)) SETTINGS max_threads = 1;

-- Dense numbers over more than 2^22 values take a bitmap of several slices, which threads fill one slice each. The
-- probes lie on both sides of the edges of the slices, which start at the smallest key. Keys of 4 bytes too.
SELECT 'bitmap slices', groupArray(x) FROM (SELECT arrayJoin([1000, 4195300, 4195301, 4195330, 8389600, 8389630, 9000970, 9001000]) AS x)
WHERE x IN (SELECT 1000 + number * 30 FROM numbers(300000));
SELECT 'bitmap slices of uint32', count() FROM numbers(910000) WHERE toUInt32(number * 10) IN (SELECT toUInt32(number * 30) FROM numbers(300000));

-- The hashes of 300,000 numbers, and the key 0, take a hash table larger than the cache of a core, which several
-- threads build and which has a filter in front of its cells. Each column probes it in another way: mostly absent
-- keys go through the filter, present keys skip it, runs of equal keys take the answer of their first key, and
-- the key 0 is kept apart from the cells.
WITH keys AS (SELECT if(number = 0, 0, intHash64(number * 5)) FROM numbers(300000))
SELECT 'hashes', countIf(intHash64(number) IN keys), countIf(intHash64(number % 300000 * 5) IN keys),
    countIf(intHash64(intDiv(number, 16) % 300000 * 5) IN keys), countIf(number IN keys)
FROM numbers(1000000);

-- A table of more than 32 MiB checks the home cell of a key before the next cell.
WITH keys AS (SELECT intHash64(number * 3) FROM numbers(2200000))
SELECT 'large hash table', countIf(intHash64(number) IN keys), countIf(intHash64(intDiv(number, 16) * 3) IN keys) FROM numbers(1000000);

-- Numbers that span less than half of the values of `UInt64` are probed after a check of the bounds of the set.
SELECT 'bounded', groupArray(x) FROM (SELECT arrayJoin([0, 999, 1000, 100004000, 100004001, 15000350997, 15000451000, 18446744073709551615]) AS x)
WHERE x IN (SELECT 1000 + number * 100003 FROM numbers(150000));

-- Numbers that span less than 2^32 take cells of 4 bytes.
SELECT 'narrow cells', count() FROM numbers(400000) WHERE number * 500 IN (SELECT 1000 + number * 1000 FROM numbers(150000));

-- Keys of 4, 16 and 32 bytes. A tuple packs a signed number, a float and a `FixedString` into a fingerprint of
-- 16 bytes, and a number, a signed number of 16 bytes and a number of 4 bytes into a fingerprint of 32 bytes. An
-- `IPv6` address keeps the order of its bytes.
SELECT 'uint32', count() FROM numbers(1000000) WHERE toUInt32(intHash64(number)) IN (SELECT toUInt32(intHash64(number * 3)) FROM numbers(300000));
SELECT 'uint128', count() FROM numbers(300000) WHERE toUInt128(intHash64(number)) IN (SELECT toUInt128(intHash64(number * 3)) FROM numbers(70000));
SELECT 'tuple', count() FROM numbers(300000)
WHERE (toInt32(number) - 150000, toFloat32(number) / 4, toFixedString(toString(number % 1000), 3))
    IN (SELECT toInt32(number * 3) - 150000, toFloat32(number * 3) / 4, toFixedString(toString(number * 3 % 1000), 3) FROM numbers(100000));
SELECT 'tuple of 32 bytes', count() FROM numbers(300000)
WHERE (number, toInt128(number) - 100000, toUInt32(number)) IN (SELECT number * 3, toInt128(number * 3) - 100000, toUInt32(number * 3) FROM numbers(40000));
SELECT 'ipv6', count() FROM numbers(300000) WHERE IPv4ToIPv6(toIPv4(number)) IN (SELECT IPv4ToIPv6(toIPv4(number * 3)) FROM numbers(70000));

-- Long strings: the filter of their tags settles most absent strings, and probes that it would not settle skip it.
WITH keys AS (SELECT concat('a_long_common_prefix_', toString(number * 7)) FROM numbers(150000))
SELECT 'long strings', countIf(concat('a_long_common_prefix_', toString(number)) IN keys),
    countIf(concat('a_long_common_prefix_', toString(number % 150000 * 7)) IN keys)
FROM numbers(1000000);

-- Without long keys, the filter settles every long probe.
SELECT 'short strings', count() FROM numbers(1000000)
WHERE if(number % 2 = 0, toString(number), concat('a_long_common_prefix_', toString(number))) IN (SELECT toString(number * 3) FROM numbers(150000));

SELECT 'fixed string', count() FROM numbers(300000) WHERE toFixedString(toString(number), 20) IN (SELECT toFixedString(toString(number * 3), 20) FROM numbers(60000));
SELECT 'row hashes', count() FROM numbers(300000) WHERE (number, toString(number)) IN (SELECT number * 3, toString(number * 3) FROM numbers(100000));

-- A `LowCardinality` key gives a fingerprint for each value of the dictionary that the rows of a chunk use.
SELECT 'low cardinality', count() FROM numbers(3000) WHERE toString(number) IN (SELECT toLowCardinality(toString(number % 1000 * 2)) FROM numbers(600000));

-- Repeated keys: a stream keeps keys that repeat soon in a set of its own, catches a cycle of 5,000 keys after a
-- while, and skips runs of equal keys.
SELECT 'repeats', count() FROM numbers(3000) WHERE number IN (SELECT number % 1000 * 2 FROM numbers(300000));
SELECT 'cycle', count() FROM numbers(30000) WHERE intHash64(number) IN (SELECT intHash64(number % 5000 * 2) FROM numbers(300000));
SELECT 'runs', count() FROM numbers(30000) WHERE number IN (SELECT intDiv(number, 64) * 2 FROM numbers(1000000));

-- Signed numbers, floats and decimals keep their order in the fingerprints.
SELECT 'int64', count() FROM numbers(1000000) WHERE toInt64(number) - 500000 IN (SELECT toInt64(number * 3) - 300000 FROM numbers(150000));
SELECT 'int32', count() FROM numbers(1000000) WHERE toInt32(number) - 500000 IN (SELECT toInt32(number * 3) - 300000 FROM numbers(300000));
SELECT 'float64', count() FROM numbers(1000000) WHERE toFloat64(number) / 4 - 100000 IN (SELECT toFloat64(number * 3) / 4 - 100000 FROM numbers(150000));
SELECT 'decimal', count() FROM numbers(1000000) WHERE toDecimal64(number, 2) / 4 - 100000 IN (SELECT toDecimal64(number * 3, 2) / 4 - 100000 FROM numbers(150000));

-- `NULL` keys and probes, with `transform_null_in` off and on.
WITH keys AS (SELECT if(number % 4 = 0, NULL, number * 3) FROM numbers(150000))
SELECT 'nullable', countIf(x IN keys), countIf(x NOT IN keys) FROM (SELECT if(number % 10 = 0, NULL, number) AS x FROM numbers(1000000));
WITH keys AS (SELECT if(number % 4 = 0, NULL, number * 3) FROM numbers(150000))
SELECT 'transform_null_in', countIf(x IN keys), countIf(x NOT IN keys) FROM (SELECT if(number % 10 = 0, NULL, number) AS x FROM numbers(1000000))
SETTINGS transform_null_in = 1;

-- `max_rows_in_set` counts distinct keys. A stream throws once its own set of repeated keys exceeds the limit,
-- and the published set throws otherwise. `max_bytes_in_set` counts the table of the published form, without
-- the filters in front of it.
SELECT 'rows limit reached', count() FROM numbers(10) WHERE number IN (SELECT number % 200000 FROM numbers(400000)) SETTINGS max_rows_in_set = 200000;
SELECT 'rows limit in a stream', count() FROM numbers(10) WHERE number IN (SELECT intHash64(number % 3000) FROM numbers(300000))
SETTINGS max_rows_in_set = 1000; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT 'rows limit when published', count() FROM numbers(10) WHERE number IN (SELECT intHash64(number) FROM numbers(300000))
SETTINGS max_rows_in_set = 1000; -- { serverError SET_SIZE_LIMIT_EXCEEDED }
SELECT 'bytes limit', count() FROM numbers(10) WHERE number IN (SELECT intHash64(number) FROM numbers(300000))
SETTINGS max_bytes_in_set = 1048576; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

-- The analysis of the primary key reads the keys of the set, which the build decodes from the fingerprints of each
-- form: the hash table of a small set of tuples, a bitmap of signed numbers, cells of 4 bytes, wide cells with
-- the key 0, and the hash table of a small set with `NULL`. `force_primary_key` checks that the analysis has the
-- keys. Beyond `use_index_for_in_with_subqueries_max_values` keys, it has none.
DROP TABLE IF EXISTS t_adaptive_set_tuples;
DROP TABLE IF EXISTS t_adaptive_set_numbers;
DROP TABLE IF EXISTS t_adaptive_set_nullable;
CREATE TABLE t_adaptive_set_tuples (a Int32, b Float64, c FixedString(3), v UInt64) ENGINE = MergeTree ORDER BY (a, b, c) SETTINGS index_granularity = 64;
INSERT INTO t_adaptive_set_tuples SELECT toInt32(number) - 100000, toFloat64(number) / 4, toFixedString(toString(number % 1000), 3), number FROM numbers(200000);
CREATE TABLE t_adaptive_set_numbers (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO t_adaptive_set_numbers SELECT number * 1000 FROM numbers(200000);
CREATE TABLE t_adaptive_set_nullable (k Nullable(Int64)) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64, allow_nullable_key = 1;
INSERT INTO t_adaptive_set_nullable SELECT if(number % 1000 = 0, NULL, toInt64(number) - 100000) FROM numbers(200000);

SELECT 'elements of a small set', count(), sum(v) FROM t_adaptive_set_tuples
WHERE (a, b, c) IN (SELECT toInt32(number * 97) - 100000, toFloat64(number * 97) / 4, toFixedString(toString(number * 97 % 1000), 3) FROM numbers(2000))
SETTINGS force_primary_key = 1;
SELECT 'elements of a bitmap', count(), sum(v) FROM t_adaptive_set_tuples WHERE a IN (SELECT toInt32(number * 7) - 100000 FROM numbers(300000))
SETTINGS force_primary_key = 1;
SELECT 'elements of narrow cells', count(), sum(k) FROM t_adaptive_set_numbers WHERE k IN (SELECT number * 7000 FROM numbers(150000))
SETTINGS force_primary_key = 1;
SELECT 'elements of wide cells', count(), sum(k) FROM t_adaptive_set_numbers WHERE k IN (SELECT if(number % 2 = 0, number * 1000, intHash64(number)) FROM numbers(150000))
SETTINGS force_primary_key = 1;
SELECT 'elements with nulls', count(), countIf(k IS NULL), sum(k) FROM t_adaptive_set_nullable
WHERE k IN (SELECT if(number % 10 = 0, NULL, toInt64(number * 7) - 100000) FROM numbers(30000))
SETTINGS transform_null_in = 1, force_primary_key = 1;
SELECT 'elements over the limit', count(), sum(v) FROM t_adaptive_set_tuples WHERE a IN (SELECT toInt32(number * 7) - 100000 FROM numbers(300000))
SETTINGS use_index_for_in_with_subqueries_max_values = 1000;

DROP TABLE t_adaptive_set_tuples;
DROP TABLE t_adaptive_set_numbers;
DROP TABLE t_adaptive_set_nullable;

-- Each case above whose keys take more than 1 MiB built its set in parallel, and no set went to disk.
SYSTEM FLUSH LOGS query_log;
SELECT 'sets built in parallel', countIf(ProfileEvents['SetsBuiltInParallel'] > 0), sum(ProfileEvents['SetsSpilledToDisk'])
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'QueryFinish' AND is_initial_query
    AND current_database = currentDatabase() AND query_kind = 'Select';
