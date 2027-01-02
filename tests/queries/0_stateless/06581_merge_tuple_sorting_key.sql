-- A merge compares the elements of a Tuple in the sorting key one after another.
-- The same rows with the elements as separate columns of the key must give the same result.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS tuple_key;
DROP TABLE IF EXISTS split_key;

CREATE TABLE src (p UInt8, a UInt64, u UUID, f Float64, n Nullable(Int32), s String, l LowCardinality(Nullable(String)), d DateTime64(3), z FixedString(3), v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100;

INSERT INTO src
SELECT
    number % 4,
    sipHash64(number, 1) % 3,
    if(sipHash64(number, 2) % 3 = 0, toUUID('00000000-0000-0000-0000-000000000000'), reinterpretAsUUID(sipHash128(sipHash64(number, 2) % 5))),
    [nan, -0., 0., inf, 1.5][sipHash64(number, 3) % 5 + 1],
    if(sipHash64(number, 4) % 3 = 0, NULL, sipHash64(number, 4) % 4 - 2),
    ['', 'a', 'aa', 'b'][sipHash64(number, 5) % 4 + 1],
    if(sipHash64(number, 6) % 3 = 0, NULL, toString(sipHash64(number, 6) % 2)),
    toDateTime64(sipHash64(number, 7) % 2 - 0.5, 3),
    ['', 'x', 'xyz'][sipHash64(number, 8) % 3 + 1],
    number
FROM numbers(20000);

SELECT 'AggregatingMergeTree';
CREATE TABLE tuple_key (k Tuple(UInt64, UUID), t Tuple(x Nullable(Int32), y Tuple(String, LowCardinality(Nullable(String)))), d DateTime64(3), v SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY (k, t, d) SETTINGS allow_nullable_key = 1;
CREATE TABLE split_key (a UInt64, u UUID, n Nullable(Int32), s String, l LowCardinality(Nullable(String)), d DateTime64(3), v SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY (a, u, n, s, l, d) SETTINGS allow_nullable_key = 1;
SYSTEM STOP MERGES tuple_key;
SYSTEM STOP MERGES split_key;
INSERT INTO tuple_key SELECT (a, u), (n, (s, l)), d, v FROM src WHERE p = 0;
INSERT INTO tuple_key SELECT (a, u), (n, (s, l)), d, v FROM src WHERE p = 1;
INSERT INTO tuple_key SELECT (a, u), (n, (s, l)), d, v FROM src WHERE p > 1;
INSERT INTO split_key SELECT a, u, n, s, l, d, v FROM src WHERE p = 0;
INSERT INTO split_key SELECT a, u, n, s, l, d, v FROM src WHERE p = 1;
INSERT INTO split_key SELECT a, u, n, s, l, d, v FROM src WHERE p > 1;
SELECT (SELECT groupArray(toString((k.1, k.2, t.1, t.2.1, t.2.2, d, v))) FROM (SELECT * FROM tuple_key FINAL ORDER BY k, t, d))
     = (SELECT groupArray(toString((a, u, n, s, l, d, v))) FROM (SELECT * FROM split_key FINAL ORDER BY a, u, n, s, l, d));
SYSTEM START MERGES tuple_key;
SYSTEM START MERGES split_key;
OPTIMIZE TABLE tuple_key FINAL;
OPTIMIZE TABLE split_key FINAL;
SELECT count(), sum(v), uniqExact(k, t, d) FROM tuple_key;
SELECT (SELECT groupArray(toString((k.1, k.2, t.1, t.2.1, t.2.2, d, v))) FROM (SELECT * FROM tuple_key ORDER BY _part_offset))
     = (SELECT groupArray(toString((a, u, n, s, l, d, v))) FROM (SELECT * FROM split_key ORDER BY _part_offset));
DROP TABLE tuple_key;
DROP TABLE split_key;

SELECT 'ReplacingMergeTree, one Tuple, descending';
CREATE TABLE tuple_key (k Tuple(Float64, FixedString(3), Nullable(Int32)), v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k DESC SETTINGS allow_nullable_key = 1, allow_experimental_reverse_key = 1;
CREATE TABLE split_key (f Float64, z FixedString(3), n Nullable(Int32), v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY (f DESC, z DESC, n DESC) SETTINGS allow_nullable_key = 1, allow_experimental_reverse_key = 1;
INSERT INTO tuple_key SELECT (f, z, n), v FROM src WHERE p < 2;
INSERT INTO tuple_key SELECT (f, z, n), v FROM src WHERE p >= 2;
INSERT INTO split_key SELECT f, z, n, v FROM src WHERE p < 2;
INSERT INTO split_key SELECT f, z, n, v FROM src WHERE p >= 2;
SELECT (SELECT groupArray(toString((k.1, k.2, k.3, v))) FROM (SELECT * FROM tuple_key FINAL ORDER BY v))
     = (SELECT groupArray(toString((f, z, n, v))) FROM (SELECT * FROM split_key FINAL ORDER BY v));
OPTIMIZE TABLE tuple_key FINAL;
OPTIMIZE TABLE split_key FINAL;
SELECT count(), sum(v) FROM tuple_key;
SELECT (SELECT groupArray(toString((k.1, k.2, k.3, v))) FROM (SELECT * FROM tuple_key ORDER BY _part_offset))
     = (SELECT groupArray(toString((f, z, n, v))) FROM (SELECT * FROM split_key ORDER BY _part_offset));

SELECT 'ORDER BY';
-- `arrayReverseSort` does not merge, and puts NULL and NaN last.
SELECT uniqExact(block) > 100 FROM (SELECT blockNumber() AS block FROM src SETTINGS max_block_size = 100);
SELECT arrayMap(x -> toString(x), a) = arrayMap(x -> toString(x), arrayReverseSort(x -> (x.1 IS NULL, x.1, x.2, isNaN(x.3), x.3, x.4, x.5), a))
FROM (SELECT groupArray(t) AS a FROM (SELECT (n, u, f, s, v) AS t FROM src ORDER BY materialize(t) DESC NULLS FIRST SETTINGS max_block_size = 100));
SELECT arrayMap(x -> toString(x), a) = arrayMap(x -> toString(x), arrayReverseSort(a))
FROM (SELECT groupArray(t) AS a FROM (SELECT (n, u, f, s, v) AS t FROM src ORDER BY materialize(t) DESC NULLS LAST SETTINGS max_block_size = 100));

SELECT 'empty Tuple';
SELECT count(), sum(v) FROM (SELECT tuple() AS t, v FROM src ORDER BY materialize(t) SETTINGS max_block_size = 100);

DROP TABLE tuple_key;
DROP TABLE split_key;
DROP TABLE src;
