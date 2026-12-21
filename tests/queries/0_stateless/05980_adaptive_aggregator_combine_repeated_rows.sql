-- When the aggregate functions of an aggregation depend on only some rows of their groups, a frozen table of
-- the adaptive aggregator combines a missed row into the last record of its partition when that record has
-- its key and no function needs the row on its own: `count` counts it, `any` needs no other row, a function
-- that selects the best row by an ordering column keeps the best row of its column and direction, and the
-- other functions that ignore repeated rows need a row only when its arguments differ. The results must be
-- those of the ordinary aggregation, and the profile events show which aggregations combined. One stream,
-- whose table freezes after its first slice of a block, at 4096 keys, so most rows miss it.

SET max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_combine_rows = 1;
SET adaptive_aggregator_freeze_threshold = 128, adaptive_aggregator_freeze_threshold_bytes = 0, adaptive_aggregator_disable_thaw = 1;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 1000000000;
SET collect_hash_table_stats_during_aggregation = 0, max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET optimize_injective_functions_in_group_by = 0;

-- 20000 keys whose rows come in runs of four: two rows of one value, then two of the next. `f` follows `x`
-- through `NaN` with and without its sign bit, `-0`, `0` and fractions, so the results show which of two
-- tied zeros and which `NaN` a function keeps. In `ordered_rows` the same `x` and `s` repeat in pairs, while
-- `t` changes on every row and ties within the runs, and `u` and `y` never repeat. `n` is NULL in the first
-- row of every run, the first row of its key too.
CREATE VIEW repeated_rows AS SELECT toUInt64(intDiv(number, 4) % 20000) AS k, intDiv(number, 2) AS x, toString(x) AS s,
    multiIf(x % 5 = 0, nan, x % 5 = 1, negate(nan), x % 5 = 2, -0., x % 5 = 3, 0., x / 5) AS f FROM numbers(200000);
CREATE VIEW ordered_rows AS SELECT toUInt64(intDiv(number, 4) % 20000) AS k, intDiv(number, 2) AS x, toString(x) AS s, number % 3 AS t,
    number AS u, number % 7 AS a, toString(number) AS y, [number] AS arr, if(number % 4 = 0, NULL, number) AS n FROM numbers(200000);

SELECT 'results';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, uniq(x), uniqExact(x), uniqHLL12(x), uniqCombined(x), uniqCombined64(x),
    uniqUpTo(3)(x), uniqUpTo(3)(x, s), arraySort(groupUniqArray(x)), groupBitOr(x), groupBitAnd(x), groupBitmap(x),
    retention(x % 2 = 0, x % 3 = 0), boundingRatio(x, x), singleValueOrNull(intDiv(x, 1000000)), min((x, s)), argMax(s, (x, s)), min(f), argMax(s, f), max(s),
    sumDistinct(x), uniqIf(x, x % 3 = 0), uniq(nullIf(x, 3)), uniqExact(toFixedString(s, 8)), count()
    FROM repeated_rows GROUP BY k);
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, uniq(x), uniqExact(x), uniqHLL12(x), uniqCombined(x), uniqCombined64(x),
    uniqUpTo(3)(x), uniqUpTo(3)(x, s), arraySort(groupUniqArray(x)), groupBitOr(x), groupBitAnd(x), groupBitmap(x),
    retention(x % 2 = 0, x % 3 = 0), boundingRatio(x, x), singleValueOrNull(intDiv(x, 1000000)), min((x, s)), argMax(s, (x, s)), min(f), argMax(s, f), max(s),
    sumDistinct(x), uniqIf(x, x % 3 = 0), uniq(nullIf(x, 3)), uniqExact(toFixedString(s, 8)), count()
    FROM repeated_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;

-- Each aggregation of functions that ignore repeated rows combines: through `-If` and the `NULL` adapter of
-- a `Nullable` argument, with a `count`, over `String`, `FixedString`, `Tuple` and floating-point arguments,
-- and `argMax` of a `Tuple` or floating-point value. A floating-point argument of `uniqUpTo` and
-- `singleValueOrNull` does not combine, because a repeated `NaN` changes their results, and neither do
-- `groupBitXor`, `anyLast`, an aggregation with `sum`, and an `Array` argument.
SELECT k, uniq(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniq';
SELECT k, uniqExact(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqExact';
SELECT k, uniqHLL12(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqHLL12';
SELECT k, uniqCombined(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqCombined';
SELECT k, uniqCombined64(x, s) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqCombined64 variadic';
SELECT k, uniqUpTo(3)(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqUpTo';
SELECT k, uniqUpTo(3)(x, s) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqUpTo variadic';
SELECT k, groupUniqArray(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 groupUniqArray';
SELECT k, groupBitOr(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 groupBitOr';
SELECT k, groupBitAnd(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 groupBitAnd';
SELECT k, groupBitmap(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 groupBitmap';
SELECT k, retention(x % 2 = 0, x % 3 = 0) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 retention';
SELECT k, boundingRatio(x, x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 boundingRatio';
SELECT k, singleValueOrNull(intDiv(x, 1000000)) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 singleValueOrNull';
SELECT k, min((x, s)) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 min of Tuple';
SELECT k, min(f) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 min of Float64';
SELECT k, argMax(s, (x, s)) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 argMax of Tuple';
SELECT k, argMax(s, f) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 argMax of Float64';
SELECT k, sumDistinct(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 sumDistinct';
SELECT k, uniqIf(x, x % 3 = 0) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqIf';
SELECT k, uniq(nullIf(x, 3)) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniq of Nullable';
SELECT k, uniq(x), max(s), count() FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniq, max and count';
SELECT k, uniqExact(toFixedString(s, 8)) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqExact of FixedString';
SELECT k, uniqUpTo(3)(f) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqUpTo of Float64';
SELECT k, singleValueOrNull(f) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 singleValueOrNull of Float64';
SELECT k, groupBitXor(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 groupBitXor';
SELECT k, anyLast(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 anyLast';
SELECT k, uniq(x), sum(x) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniq and sum';
SELECT k, uniqExact([x]) FROM repeated_rows GROUP BY k FORMAT Null SETTINGS log_comment = '05980 uniqExact of Array';

-- Each shape of a row selection, with and without the adaptive aggregator. `argMax` keeps its best row among
-- the rows of equal `x`, the earlier on a tie of `t`. `any` and `count` are not compared, so they combine
-- every row of a key. `max(x)` beside `argMax(a, t)`, and `argMax(arr, u)` beside `max(x)`, order by another
-- column, so each keeps a row of its own, in a group that reads no column of the other. `max(s)` of a
-- `String` orders by a column without an integer rank, so it is compared. The two groups of `min(t), max(t)`
-- read the same column and keep their rows among the rows of equal `x`. `any` of a `Nullable` argument goes
-- through the `NULL` adapter, so it is compared and takes the first value that is not NULL.
SELECT 'shapes';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, argMax(a, t), uniq(x) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 argMax and uniq';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, argMax(a, t), uniq(x) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y), uniq(x) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 any and uniq';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y), uniq(x) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 any';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y), count() FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 any and count';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y), count() FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count(), count(u) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 two counts';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, count(), count(u) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, argMax(a, t), max(x), max(s) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 argMax and compared max';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, argMax(a, t), max(x), max(s) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, max(x), argMax(arr, u) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 two groups with an Array';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, max(x), argMax(arr, u) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, min(t), max(t), uniq(x) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 two groups and uniq';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, min(t), max(t), uniq(x) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(n) FROM ordered_rows GROUP BY k) SETTINGS log_comment = '05980 any of Nullable';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(n) FROM ordered_rows GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;

-- Two keys take turns in runs of eight rows with one value, so the repeats of a key combine through the tail
-- of its partition. Then keys of two equal rows, whose second row combines into the first, turn into keys of
-- one row, which combine with nothing: the tails close in the middle of a block, and every later miss stages
-- a record of its own, which carries its row for the `count`.
SELECT 'tails';
SELECT count(), sum(u) FROM (SELECT intDiv(number, 8) * 2 + number % 2 AS k, uniqExact(intDiv(number, 8)) AS u FROM numbers(200000) GROUP BY k)
    SETTINGS log_comment = '05980 tails taking turns';
SELECT count(), sum(u), sum(c) FROM (SELECT if(number < 100000, intDiv(number, 2), number) AS k, uniqExact(k) AS u, count() AS c
    FROM numbers(200000) GROUP BY k) SETTINGS log_comment = '05980 closed tails';

-- Keys of one row, but for two rows of the second block around the start of its sixth chunk of 1024 rows,
-- which share a key. The tails close in the first block, so the second row combines as a repeat of the
-- previous miss. With two groups the repeat ranks its own chunk and the chunk of the row that it repeats,
-- which no repeat ranked before. `argMax` keeps the second row and `argMin` the first, so the record carries
-- the slot fields of `argMin`.
CREATE VIEW one_repeat AS SELECT number AS x, if(number = 13312, 13311, number) AS k, (number * 7919) % 1000003 AS o FROM numbers(16384);
SELECT count(), sum(a), sum(b) FROM (SELECT k, argMax(x, o) AS a, argMin(x, o) AS b FROM one_repeat GROUP BY k)
    SETTINGS log_comment = '05980 a repeat across chunks after the tails closed';
SELECT count(), sum(a), sum(b) FROM (SELECT k, argMax(x, o) AS a, argMin(x, o) AS b FROM one_repeat GROUP BY k)
    SETTINGS enable_adaptive_aggregator = 0;

-- 200 keys of 1000 rows in blocks of 100 rows, so the rows of a key reach its record after the record is
-- written. A written record takes the rows of `any` and `count` in its multiplicity, up to 255, and a record
-- whose arguments compare takes no row once written. A written record of two groups takes a row that is
-- better in no group, as every row of `min(c), max(c)` is after the first block of its key, in its
-- multiplicity. A row better in every group, as every row of `argMax(a, t), max(u)` is, replaces it. A row
-- better in one group only, as every row of `min(t), max(t)` is, stages a record of its own.
CREATE VIEW long_runs AS SELECT intDiv(number, 1000) AS k, intDiv(number, 2) AS x, toString(number) AS y, number % 7 AS c,
    number AS t, number AS u, number % 3 AS a FROM numbers(200000);
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y), count() FROM long_runs GROUP BY k)
    SETTINGS max_block_size = 100, log_comment = '05980 written tails of any and count';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, any(y), count() FROM long_runs GROUP BY k) SETTINGS max_block_size = 100, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, uniq(x), count() FROM long_runs GROUP BY k)
    SETTINGS max_block_size = 100, log_comment = '05980 written tails of uniq and count';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, uniq(x), count() FROM long_runs GROUP BY k) SETTINGS max_block_size = 100, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, min(c), max(c), count() FROM long_runs GROUP BY k)
    SETTINGS max_block_size = 100, log_comment = '05980 written tails of two groups, no better row';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, min(c), max(c), count() FROM long_runs GROUP BY k) SETTINGS max_block_size = 100, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, argMax(a, t), max(u), count() FROM long_runs GROUP BY k)
    SETTINGS max_block_size = 100, log_comment = '05980 written tails of two groups, better rows';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, argMax(a, t), max(u), count() FROM long_runs GROUP BY k) SETTINGS max_block_size = 100, enable_adaptive_aggregator = 0;
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, min(t), max(t), count() FROM long_runs GROUP BY k)
    SETTINGS max_block_size = 100, log_comment = '05980 written tails of two groups, rows better in one';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, min(t), max(t), count() FROM long_runs GROUP BY k) SETTINGS max_block_size = 100, enable_adaptive_aggregator = 0;

-- A block of a part has one constant key, `_part_index`, which misses a table frozen at one key. The argument
-- of `any` is constant in a part, so its result does not depend on the order in which the part is read. The
-- aggregations of a `MergeTree` table whose profile events the test checks run without parallel replicas:
-- those aggregate on the replicas, and the query's entry in the query log holds none of their events.
SELECT 'constant keys';
CREATE TABLE parts (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS index_granularity = 1024;
SYSTEM STOP MERGES parts;
INSERT INTO parts SELECT number FROM numbers(0, 4096);
INSERT INTO parts SELECT number FROM numbers(4096, 4096);
INSERT INTO parts SELECT number FROM numbers(8192, 4096);
INSERT INTO parts SELECT number FROM numbers(12288, 4096);
SELECT _part_index AS p, uniqExact(intDiv(n, 2)) FROM parts GROUP BY p ORDER BY p
    SETTINGS adaptive_aggregator_freeze_threshold = 1, max_block_size = 1024, optimize_aggregation_in_order = 0,
    optimize_group_by_constant_keys = 1, enable_parallel_replicas = 0, log_comment = '05980 constant keys';
SELECT _part_index AS p, argMax(n, n), uniqExact(intDiv(n, 2)) FROM parts GROUP BY p ORDER BY p
    SETTINGS adaptive_aggregator_freeze_threshold = 1, max_block_size = 1024, optimize_aggregation_in_order = 0,
    optimize_group_by_constant_keys = 1, enable_parallel_replicas = 0, log_comment = '05980 constant keys with an ordering group';
SELECT _part_index AS p, any(intDiv(n, 4096)), count() FROM parts GROUP BY p ORDER BY p
    SETTINGS adaptive_aggregator_freeze_threshold = 1, max_block_size = 1024, optimize_aggregation_in_order = 0,
    optimize_group_by_constant_keys = 1, enable_parallel_replicas = 0, log_comment = '05980 constant keys of any';

-- A `Sparse` argument compares through the index of each row's value. Pairs of rows with a mostly zero `v`,
-- then keys that never repeat, which close the tails, then pairs again, which the watch of the closed tails
-- compares. The aggregation whose events the test checks runs without parallel replicas, as those of
-- `parts` do.
SELECT 'sparse';
CREATE TABLE sparse_values (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO sparse_values SELECT multiIf(number < 100000, intDiv(number, 2), number < 200000, number, intDiv(number, 2) + 1000000),
    if(number % 10 = 0 AND (number < 100000 OR number >= 200000), number, 0) FROM numbers(300000);
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, uniqExact(v) FROM sparse_values GROUP BY k) SETTINGS enable_parallel_replicas = 0, log_comment = '05980 sparse';
SELECT count(), sum(cityHash64(*)) FROM (SELECT k, uniqExact(v) FROM sparse_values GROUP BY k) SETTINGS enable_adaptive_aggregator = 0;

-- The bucket top-K bounds the rank of a group by the rows that its records carry. A rank of `uniqExact` is
-- compared, so each record carries at most one of its values, and a rank of `count` counts the rows of its
-- records.
SELECT 'bucket top-K';
SELECT (SELECT arraySort(groupArray(u)) FROM (SELECT k, uniqExact(x) AS u FROM repeated_rows GROUP BY k ORDER BY u DESC LIMIT 3))
    = (SELECT arraySort(groupArray(u)) FROM (SELECT k, uniqExact(x) AS u FROM repeated_rows GROUP BY k ORDER BY u DESC LIMIT 3
        SETTINGS enable_adaptive_aggregator = 0))
    SETTINGS query_plan_aggregation_bucket_top_k = 1, max_threads = 4, log_comment = '05980 bucket top-K';
SELECT (SELECT arraySort(groupArray(c)) FROM (SELECT k, uniq(x), count() AS c FROM repeated_rows GROUP BY k ORDER BY c DESC LIMIT 3))
    = (SELECT arraySort(groupArray(c)) FROM (SELECT k, uniq(x), count() AS c FROM repeated_rows GROUP BY k ORDER BY c DESC LIMIT 3
        SETTINGS enable_adaptive_aggregator = 0))
    SETTINGS query_plan_aggregation_bucket_top_k = 1, max_threads = 4, log_comment = '05980 bucket top-K by count';

SYSTEM FLUSH LOGS query_log;
SELECT replaceOne(log_comment, '05980 ', '') AS aggregation, ProfileEvents['AdaptiveAggregationCombinedRows'] > 0 AS combined,
    ProfileEvents['AdaptiveAggregationTailClosures'] > 0 AS closed_tails
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '05980 %' AND event_date >= yesterday()
ORDER BY event_time_microseconds;

-- Without keys a function that ignores repeated rows, also `any`, `argMax` and a floating-point `min` or
-- `max`, adds a constant argument once, and the values of a `LowCardinality(String)` argument once each, in
-- the order of their first rows. A floating-point constant keeps its bytes: `-0` and a `NaN` with its sign bit.
SELECT 'without keys';
SELECT uniqCombined(5), uniqUpTo(3)(5), groupBitOr(5), groupBitAnd(5), groupBitmap(toUInt64(5)), retention(1, 1), boundingRatio(1, 2),
    singleValueOrNull(5), groupBitmapOr(bitmapBuild([toUInt64(5)])), groupBitmapAnd(bitmapBuild([toUInt64(5)])), any(5), argMax(5, 3),
    min(-0.), hex(reinterpretAsUInt64(max(negate(nan))))
FROM numbers(10000);
SELECT uniqCombined(toLowCardinality(s)), uniqUpTo(3)(toLowCardinality(s)), singleValueOrNull(toLowCardinality(s)), any(toLowCardinality(s))
FROM (SELECT toString(intDiv(number, 5000)) AS s FROM numbers(10000));
