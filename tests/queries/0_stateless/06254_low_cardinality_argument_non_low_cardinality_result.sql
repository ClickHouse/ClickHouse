-- A function whose result cannot be LowCardinality, with one LowCardinality(String) argument and constant others,
-- runs once per value the block uses. Each line compares it with the same function over the plain column.

SET max_block_size = 1000;

DROP DICTIONARY IF EXISTS dict;
DROP TABLE IF EXISTS dict_source;
DROP TABLE IF EXISTS lc;

CREATE TABLE dict_source (k String, c1 String, c2 UInt64, c3 Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO dict_source SELECT concat('a', toString(number)), concat('v', toString(number)), number * 3, range(number % 4) FROM numbers(30);
CREATE DICTIONARY dict (k String, c1 String, c2 UInt64, c3 Array(UInt8)) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'dict_source')) LIFETIME(0) LAYOUT(COMPLEX_KEY_HASHED());

-- Tuple
SELECT sum(cityHash64(dictGet('dict', ('c1', 'c2', 'c3'), s))) = sum(cityHash64(dictGet('dict', ('c1', 'c2', 'c3'), CAST(s AS String))))
FROM (SELECT toLowCardinality(concat('a', toString(number % 37))) AS s FROM numbers(20000));

-- Map
SELECT sum(cityHash64(extractKeyValuePairs(s))) = sum(cityHash64(extractKeyValuePairs(CAST(s AS String))))
FROM (SELECT toLowCardinality(concat('k', toString(number % 13), ':', toString(number % 5), ',z:', toString(number % 3))) AS s FROM numbers(20000));

-- Decimal
SELECT sum(cityHash64(toDecimal64(s, 2))) = sum(cityHash64(toDecimal64(CAST(s AS String), 2)))
FROM (SELECT toLowCardinality(concat(toString(number % 25), '.25')) AS s FROM numbers(20000));

-- Nullable(Decimal) over LowCardinality(Nullable(String))
SELECT sum(cityHash64(toDecimal64OrNull(s, 2))) = sum(cityHash64(toDecimal64OrNull(CAST(s AS Nullable(String)), 2)))
FROM (SELECT toLowCardinality(if(number % 7 = 0, NULL, concat('1.', toString(number % 13)))) AS s FROM numbers(20000));

-- FixedString dictionary
SELECT sum(cityHash64(toDecimal64(s, 2))) = sum(cityHash64(toDecimal64(CAST(s AS FixedString(3)), 2)))
FROM (SELECT toLowCardinality(toFixedString(concat(toString(number % 10), '.5'), 3)) AS s FROM numbers(20000));

-- AggregateFunction states, finalized per row and merged
SELECT (SELECT (sum(cityHash64(finalizeAggregation(st))), arraySort(groupUniqArrayMerge(st)))
        FROM (SELECT initializeAggregation('groupUniqArrayState', s) AS st FROM (SELECT toLowCardinality(concat('a', toString(number % 37))) AS s FROM numbers(20000))))
     = (SELECT (sum(cityHash64(finalizeAggregation(st))), arraySort(groupUniqArrayMerge(st)))
        FROM (SELECT initializeAggregation('groupUniqArrayState', s) AS st FROM (SELECT concat('a', toString(number % 37)) AS s FROM numbers(20000))));

-- An unseeded groupArraySample draws for every row, also when the arguments repeat within one block or are constant.
SELECT k, uniqExact(finalizeAggregation(st)) > 1
FROM (SELECT toLowCardinality(toString(number % 2)) AS k, initializeAggregation('groupArraySampleArrayArgMinState(1)', ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'], k) AS st FROM numbers(10000))
GROUP BY k ORDER BY k SETTINGS max_block_size = 10000, max_threads = 1;
SELECT uniqExact(finalizeAggregation(initializeAggregation('groupArraySampleArrayState(1)', ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']))) > 1 FROM numbers(200);

-- The Tuple combinator must propagate determinism from every nested aggregate.
SELECT k, uniqExact(finalizeAggregation(st)) > 1
FROM (SELECT toLowCardinality(toString(number % 2)) AS k, initializeAggregation('groupArraySampleArrayTupleArgMinState(1)', tuple(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h']), k) AS st FROM numbers(10000))
GROUP BY k ORDER BY k SETTINGS max_block_size = 10000, max_threads = 1;
SELECT uniqExact(finalizeAggregation(initializeAggregation('groupArraySampleArrayTupleState(1)', tuple(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])))) > 1 FROM numbers(200);
SELECT uniqExact(finalizeAggregation(initializeAggregation('groupArraySampleArrayTupleState(1)', tuple([NULL], ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])))) > 1 FROM numbers(200);
SELECT uniqExact(arrayReduce('groupArraySampleArrayTuple(1)', [tuple(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])])) > 1 FROM numbers(200);
SELECT uniqExact(finalizeAggregation(initializeAggregation('groupArraySampleArrayTupleState(1, 42)', tuple(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'])))) = 1 FROM numbers(200);

-- Controls that keep the per-row path: an Array result, a numeric dictionary, a dictionary larger than half the block.
SELECT sum(cityHash64(splitByChar(',', s))) = sum(cityHash64(splitByChar(',', CAST(s AS String))))
FROM (SELECT toLowCardinality(concat('a', toString(number % 37), ',b', toString(number % 5))) AS s FROM numbers(20000));
SELECT sum(cityHash64(toDecimal64(s, 2))) = sum(cityHash64(toDecimal64(CAST(s AS UInt8), 2)))
FROM (SELECT toLowCardinality(toUInt8(number % 9)) AS s FROM numbers(20000));
SELECT sum(cityHash64(toDecimal64(s, 2))) = sum(cityHash64(toDecimal64(CAST(s AS String), 2)))
FROM (SELECT toLowCardinality(toString(number)) AS s FROM numbers(20000));

-- A MergeTree column whose dictionary holds values the filtered rows do not use; they would throw.
CREATE TABLE lc (id UInt64, k LowCardinality(String), s LowCardinality(String), ns LowCardinality(Nullable(String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO lc SELECT number, concat('a', toString(number % 41)),
    if(number % 37 < 30, concat(toString(number % 37), '.5'), concat('bad', toString(number % 37))),
    if(number % 7 = 0, NULL, concat(toString(number % 41), '.1')) FROM numbers(100000);

SELECT sum(toDecimal64(s, 2)) = sum(toDecimal64(CAST(s AS String), 2)) FROM lc WHERE id % 37 < 30;
SELECT sum(cityHash64(dictGet('dict', ('c1', 'c2', 'c3'), k))) = sum(cityHash64(dictGet('dict', ('c1', 'c2', 'c3'), CAST(k AS String)))) FROM lc WHERE id % 3 = 0;
SELECT sum(cityHash64(toDecimal64OrNull(ns, 2))) = sum(cityHash64(toDecimal64OrNull(CAST(ns AS Nullable(String)), 2))) FROM lc;

-- The dictionary always holds the default value '', which toDecimal64 refuses; no row uses it.
SELECT sum(toDecimal64(x, 2)) FROM (SELECT toLowCardinality(concat(toString(number % 10), '.5')) AS x FROM numbers(10000));

-- The function runs once per value of each block, not once per row.
SELECT count() FROM (SELECT toLowCardinality(if(number % 7 = 0, NULL, concat('1.', toString(number % 13)))) AS ns FROM numbers(10000))
WHERE NOT ignore(toDecimal64OrNull(ns, 2)) SETTINGS log_comment = '06254_per_value' FORMAT Null;
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['DefaultImplementationForNullsRows'] < 1000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06254_per_value' AND type = 'QueryFinish';

DROP TABLE lc;
DROP DICTIONARY dict;
DROP TABLE dict_source;
