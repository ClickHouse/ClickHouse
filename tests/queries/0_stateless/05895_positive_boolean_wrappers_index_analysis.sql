-- Random settings limits: use_query_condition_cache=(0, 0); force_primary_key_reverse_order=(0, 0)
-- The keys below convert to or from a text, which depends on the settings of a query.
SET allow_unstable_functions_in_keys = 1;

-- The granule counts below assume ascending keys: a descending key moves the boundary granule.
-- The analyzer removes `= true`, `!= false`, `IN (true)` and `IS TRUE` around a non-Nullable boolean function,
-- so the primary key, partition and skip indexes see the bare predicate.
-- https://github.com/ClickHouse/ClickHouse/issues/110012, https://github.com/ClickHouse/ClickHouse/issues/79712

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS e_pk;
DROP TABLE IF EXISTS e_pk2;
DROP TABLE IF EXISTS e_part;
DROP TABLE IF EXISTS e_mm;
DROP TABLE IF EXISTS e_bf;
DROP TABLE IF EXISTS e_and;
DROP TABLE IF EXISTS e_mod;
DROP TABLE IF EXISTS e_tz;
DROP TABLE IF EXISTS e_tz_mm;

CREATE TABLE t
(
    k String,
    ps String,
    s String,
    ns Nullable(String),
    arr Array(String),
    INDEX i_tk s TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_txt ns TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX i_bf arr TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree PARTITION BY ps ORDER BY k
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;

INSERT INTO t SELECT 'k' || leftPad(toString(number), 2, '0'), if(number < 8, 'a', 'b'), 'w' || toString(number),
    if(number % 2 = 0, 'w' || toString(number), NULL), ['f' || toString(number)] FROM numbers(16);

-- Selected parts and granules. Plan-based parallel replicas prefix these EXPLAIN lines with `│`.
SELECT 'pk bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(k, 'k05')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk = true', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(k, 'k05') = true) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk != false', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(k, 'k05') != false) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk IN (true)', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(k, 'k05') IN (true)) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk IS TRUE', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(k, 'k05') IS TRUE) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk LIKE = true', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE (k LIKE 'k05%') = true) WHERE explain LIKE '%Parts: % | Granules: %';

-- The partition key's Min-Max index is the first `Parts:` line after the summary.
SELECT 'partition bare', arrayStringConcat(groupArray(trimBoth(replaceAll(explain, '│', ''))), ', ') FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(ps, 'b')) WHERE explain LIKE '%Parts: %';
SELECT 'partition = true', arrayStringConcat(groupArray(trimBoth(replaceAll(explain, '│', ''))), ', ') FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE startsWith(ps, 'b') = true) WHERE explain LIKE '%Parts: %';

SELECT 'tokenbf bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE hasToken(s, 'w5')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'tokenbf = true', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE hasToken(s, 'w5') = true) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'tokenbf != false', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE hasToken(s, 'w5') != false) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'tokenbf IN (true)', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE hasToken(s, 'w5') IN (true)) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'tokenbf IS TRUE', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE hasToken(s, 'w5') IS TRUE) WHERE explain LIKE '%Parts: % | Granules: %';

SELECT 'bloom_filter bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE has(arr, 'f5')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'bloom_filter = 1', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE has(arr, 'f5') = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'bloom_filter = true', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT k FROM t WHERE has(arr, 'f5') = true) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'bloom_filter = 0', count() FROM t WHERE has(arr, 'f5') = 0 SETTINGS use_skip_indexes = 1;
SELECT 'bloom_filter = 0 no index', count() FROM t WHERE has(arr, 'f5') = 0 SETTINGS use_skip_indexes = 0;

-- A Nullable predicate keeps its wrapper.
SELECT 'nullable = true', count() FROM (EXPLAIN QUERY TREE SELECT k FROM t WHERE hasToken(ns, 'w4') = true) WHERE explain LIKE '%function_name: equals%';
SELECT 'nullable values', countIf(hasToken(ns, 'w4') = true), countIf(hasToken(ns, 'w4') != false), countIf(hasToken(ns, 'w4') IN (true)), countIf(hasToken(ns, 'w4') IS TRUE), countIf(isNull(hasToken(ns, 'w4') IS TRUE)) FROM t;
SELECT 'nullable null_in', countIf(hasToken(ns, 'w4') IN (true)) FROM t SETTINGS transform_null_in = 1;
SELECT 'nullable direct read', count() FROM t WHERE (hasToken(ns, 'w4') GLOBAL IN (true)) OR isNull(hasToken(ns, 'w4'))
    SETTINGS query_plan_direct_read_from_text_index = 1, optimize_move_to_prewhere = 0, query_plan_optimize_count_from_text_index = 0;
SELECT 'nullable no direct read', count() FROM t WHERE (hasToken(ns, 'w4') GLOBAL IN (true)) OR isNull(hasToken(ns, 'w4'))
    SETTINGS query_plan_direct_read_from_text_index = 0, optimize_move_to_prewhere = 0, query_plan_optimize_count_from_text_index = 0;

CREATE TABLE m (x Nullable(UInt8), y UInt8, z UInt8) ENGINE = Memory;
INSERT INTO m VALUES (NULL, 0, 0);
-- `IS TRUE` turns NULL into 0, so `intDiv` is not evaluated for that row.
SELECT 'nullable short circuit', count() FROM m WHERE ((x = 1) IS TRUE AND intDiv(1, y)) OR z;

-- The rewrite returns the same values in the SELECT list.
SELECT 'select list wrappers', count() FROM (EXPLAIN QUERY TREE SELECT hasToken(s, 'w5') != false, hasToken(s, 'w5') IN (true), hasToken(s, 'w5') IS TRUE FROM t)
    WHERE explain LIKE '%function_name: notEquals%' OR explain LIKE '%function_name: in,%' OR explain LIKE '%function_name: isNotDistinctFrom%';
SELECT 'values positive',
    groupArray(hasToken(s, 'w5') = true) = groupArray(hasToken(s, 'w5')),
    groupArray(hasToken(s, 'w5') != false) = groupArray(hasToken(s, 'w5')),
    groupArray(hasToken(s, 'w5') IN (true)) = groupArray(hasToken(s, 'w5')),
    groupArray(hasToken(s, 'w5') IS TRUE) = groupArray(hasToken(s, 'w5'))
FROM t;
SELECT 'values negative',
    groupArray(hasToken(s, 'w5') = false) = groupArray(NOT hasToken(s, 'w5')),
    groupArray(hasToken(s, 'w5') != true) = groupArray(NOT hasToken(s, 'w5')),
    groupArray(hasToken(s, 'w5') IN (false)) = groupArray(NOT hasToken(s, 'w5')),
    groupArray(hasToken(s, 'w5') IS FALSE) = groupArray(NOT hasToken(s, 'w5'))
FROM t;
SELECT 'values null_in', groupArray(hasToken(s, 'w5') IN (true)) = groupArray(hasToken(s, 'w5')) FROM t SETTINGS transform_null_in = 1;
-- `and` over a `Bool` returns `Bool`; the new forms keep their `UInt8` result.
SELECT 'bool result', (materialize(true) AND number = 0) != false, (materialize(true) AND number = 0) IN (true), (materialize(true) AND number = 0) IS TRUE FROM numbers(1);
SELECT 'global not null in', count() FROM (EXPLAIN QUERY TREE SELECT (number GLOBAL NOT IN (1, 2)) != false FROM numbers(3) SETTINGS transform_null_in = 1) WHERE explain LIKE '%function_name: notEquals%';

-- With `group_by_use_nulls` the keys become Nullable.
SELECT (2 = dummy) IS TRUE GROUP BY GROUPING SETS ((1)) SETTINGS group_by_use_nulls = 1;
SELECT (2 = dummy) != false GROUP BY GROUPING SETS ((1)) SETTINGS group_by_use_nulls = 1;
SELECT (2 = dummy) IN (true) GROUP BY GROUPING SETS ((1)) SETTINGS group_by_use_nulls = 1;
SELECT (dummy = 0) IS TRUE, (dummy = 0) != false, (dummy = 0) IN (true) FROM system.one GROUP BY dummy = 0 WITH ROLLUP ORDER BY ALL SETTINGS group_by_use_nulls = 1;

-- A key expression that is itself the predicate is used by the bare predicate and by its wrapped form.
CREATE TABLE e_pk (url String) ENGINE = MergeTree ORDER BY startsWith(url, 'https')
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_pk SELECT if(number < 4, 'https://a', 'http://b') FROM numbers(16);
CREATE TABLE e_pk2 (url String) ENGINE = MergeTree ORDER BY (startsWith(url, 'https'), url)
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_pk2 SELECT if(number < 4, 'https://a', 'http://b') FROM numbers(16);
CREATE TABLE e_part (arr Array(String)) ENGINE = MergeTree PARTITION BY has(arr, 'x') ORDER BY tuple()
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_part SELECT if(number < 4, ['x'], ['y']) FROM numbers(16);
CREATE TABLE e_mm (arr Array(String), INDEX i_mm has(arr, 'x') TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_mm SELECT if(number < 4, ['x'], ['y']) FROM numbers(16);

SELECT 'pk expr bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT url FROM e_pk WHERE startsWith(url, 'https')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk expr = 1', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT url FROM e_pk WHERE startsWith(url, 'https') = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk2 expr bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT url FROM e_pk2 WHERE startsWith(url, 'https')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'pk2 expr = 1', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT url FROM e_pk2 WHERE startsWith(url, 'https') = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'partition expr bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_part WHERE has(arr, 'x')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'partition expr = 1', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_part WHERE has(arr, 'x') = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'minmax expr bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_mm WHERE has(arr, 'x')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'minmax expr = 1', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_mm WHERE has(arr, 'x') = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'expr values', (SELECT count() FROM e_pk WHERE startsWith(url, 'https')), (SELECT count() FROM e_pk2 WHERE startsWith(url, 'https')), (SELECT count() FROM e_part WHERE has(arr, 'x')), (SELECT count() FROM e_mm WHERE has(arr, 'x'));
-- A bare key function that is not 0/1 is not read as `key != 0`: a partition key stores `modulo` as `moduloLegacy`, which
-- differs for negative operands, and the key values of `toUnixTimestamp(s)` were computed in the `session_timezone` of the insert.
CREATE TABLE e_mod (a Int32, b UInt32) ENGINE = MergeTree PARTITION BY modulo(a, b) ORDER BY tuple();
INSERT INTO e_mod VALUES (-6, 10), (-10, 10), (4, 10), (0, 10);
SELECT 'modulo partition values', (SELECT arraySort(groupArray(a)) FROM e_mod WHERE modulo(a, b)), (SELECT arraySort(groupArray(a)) FROM e_mod WHERE NOT modulo(a, b));
CREATE TABLE e_tz (s String) ENGINE = MergeTree PARTITION BY toUnixTimestamp(s) ORDER BY tuple();
CREATE TABLE e_tz_mm (s String, INDEX i_mm toUnixTimestamp(s) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_tz SETTINGS session_timezone = 'UTC' VALUES ('1970-01-01 00:00:00'), ('1970-01-01 09:00:00');
INSERT INTO e_tz_mm SETTINGS session_timezone = 'UTC' VALUES ('1970-01-01 00:00:00'), ('1970-01-01 09:00:00');
SELECT 'timezone partition bare', arraySort(groupArray(s)) FROM e_tz WHERE toUnixTimestamp(s) SETTINGS session_timezone = 'America/New_York';
SELECT 'timezone partition not', arraySort(groupArray(s)) FROM e_tz WHERE NOT toUnixTimestamp(s) SETTINGS session_timezone = 'Asia/Tokyo';
SELECT 'timezone minmax bare', arraySort(groupArray(s)) FROM e_tz_mm WHERE toUnixTimestamp(s) SETTINGS session_timezone = 'America/New_York';
SELECT 'timezone minmax not', arraySort(groupArray(s)) FROM e_tz_mm WHERE NOT toUnixTimestamp(s) SETTINGS session_timezone = 'Asia/Tokyo';
-- A 0/1 function that is a `bloom_filter` index expression; `toUInt8(length(arr))` (1 or 2) is not read as `= 1`.
CREATE TABLE e_bf (arr Array(String), INDEX i_bf has(arr, 'x') TYPE bloom_filter GRANULARITY 1, INDEX i_len toUInt8(length(arr)) TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_bf SELECT if(number < 4, ['x'], ['y', 'z']) FROM numbers(16);
SELECT 'bloom_filter expr bare', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_bf WHERE has(arr, 'x')) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'bloom_filter expr = 1', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_bf WHERE has(arr, 'x') = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'bloom_filter expr IN (true)', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT arr FROM e_bf WHERE has(arr, 'x') IN (true)) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'bloom_filter expr values', (SELECT count() FROM e_bf WHERE has(arr, 'x')), (SELECT count() FROM e_bf WHERE has(arr, 'x') = 0), (SELECT count() FROM e_bf WHERE toUInt8(length(arr)));
-- `and` keeps the new wrappers, so a key on the whole `a AND b` still matches the forms index analysis does not unwrap.
CREATE TABLE e_and (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY (a AND b)
SETTINGS index_granularity = 1, index_granularity_bytes = 10485760;
INSERT INTO e_and SELECT number < 4, number < 4 FROM numbers(16);
SELECT 'and expr GLOBAL IN (true)', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT a FROM e_and WHERE (a AND b) GLOBAL IN (true)) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'and expr null_in', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT a FROM e_and WHERE (a AND b) IN (true) SETTINGS transform_null_in = 1) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'and expr != true', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT a FROM e_and WHERE (a AND b) != true) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'and expr values', (SELECT count() FROM e_and WHERE (a AND b) GLOBAL IN (true)), (SELECT count() FROM e_and WHERE (a AND b) IN (true) SETTINGS transform_null_in = 1), (SELECT count() FROM e_and WHERE (a AND b) != true), (SELECT count() FROM e_and WHERE (a AND b) IS TRUE);
-- With ROLLUP, CUBE, GROUPING SETS, WITH TOTALS or WITH FILL the wrappers outside WHERE are kept: a key and its wrapped spelling stay
-- two keys, and an expression does not become equal to a key whose value is filled in.
SELECT 'grouping sets', startsWith(toString(number), '1') AS a, startsWith(toString(number), '1') IS TRUE AS b, count() FROM numbers(2) GROUP BY GROUPING SETS ((a), (b)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'grouping sets no nulls', startsWith(toString(number), '1') AS a, startsWith(toString(number), '1') IS TRUE AS b, count() FROM numbers(2) GROUP BY GROUPING SETS ((a), (b)) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT 'grouping sets = 1', number = 1 AS a, (number = 1) = 1 AS b, count() FROM numbers(2) GROUP BY GROUPING SETS ((a), (b)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'grouping sets or chain', number = 1 OR number = 2 OR number = 3 AS a, (number = 1 OR number = 2 OR number = 3) IS TRUE AS b, count() FROM numbers(4) GROUP BY GROUPING SETS ((a), (b)) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'grouping sets and chain', number != 1 AND number != 2 AND number != 3 AS a, (number != 1 AND number != 2 AND number != 3) IS TRUE AS b, count() FROM numbers(4) GROUP BY GROUPING SETS ((a), (b)) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT 'rollup', number = 1 AS a, (number = 1) != false AS b, count() FROM numbers(2) GROUP BY ROLLUP(a, b) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'cube', number = 1 AS a, (number = 1) IN (true) AS b, count() FROM numbers(2) GROUP BY CUBE(a, b) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'same grouping set', number = 1 AS a, (number = 1) IS TRUE AS b, count() FROM numbers(2) GROUP BY GROUPING SETS ((a, b), ()) ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'same grouping set wrappers', count() FROM (EXPLAIN QUERY TREE SELECT number = 1 AS a, (number = 1) IS TRUE AS b, count() FROM numbers(2) GROUP BY GROUPING SETS ((a, b), ())) WHERE explain LIKE '%isNotDistinctFrom%';
SELECT 'having', number, (number != 0) IS TRUE AS k, count() FROM numbers(2) GROUP BY GROUPING SETS ((number), (k)) HAVING number != 0 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT 'having = 1', number, (number != 0) = 1 AS k, count() FROM numbers(2) GROUP BY GROUPING SETS ((number), (k)) HAVING number != 0 ORDER BY ALL SETTINGS group_by_use_nulls = 1;
SELECT 'select list', number, (number != 0) IS TRUE AS k, number != 0, count() FROM numbers(2) GROUP BY GROUPING SETS ((number), (k)) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT 'select list not', number, NOT (number != 0) AS k, (number != 0) IS FALSE, count() FROM numbers(2) GROUP BY GROUPING SETS ((number), (k)) ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT 'order by', number, (number != 0) != false AS k FROM numbers(2) GROUP BY GROUPING SETS ((number), (k)) ORDER BY number != 0, number, k SETTINGS group_by_use_nulls = 0;
SELECT 'totals', number, (number = 0) IS TRUE AS k, number = 0 FROM numbers(2) GROUP BY number, k WITH TOTALS ORDER BY ALL;
SELECT 'rollup where', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT hasToken(s, 'w5') IS TRUE AS w FROM t WHERE hasToken(s, 'w5') = true GROUP BY ROLLUP(w)) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'rollup where alias', trimBoth(replaceAll(explain, '│', '')) FROM (EXPLAIN indexes = 1 SELECT hasToken(s, 'w5') = true AS w FROM t WHERE w GROUP BY ROLLUP(w)) WHERE explain LIKE '%Parts: % | Granules: %';
SELECT 'where alias', number, (number != 0) IS TRUE AS k, count() FROM numbers(3) WHERE k OR number = 0 GROUP BY GROUPING SETS ((number), (k)) HAVING number != 0 ORDER BY ALL SETTINGS group_by_use_nulls = 0;
SELECT 'with fill', a, b FROM (SELECT startsWith(toString(number), '1') AS a, startsWith(toString(number), '1') IS TRUE AS b FROM numbers(1) ORDER BY a WITH FILL FROM 0 TO 2 STEP 1) ORDER BY ALL;
SELECT 'with fill = 1', a, b FROM (SELECT number = 5 AS a, (number = 5) = 1 AS b FROM numbers(1) ORDER BY a WITH FILL FROM 0 TO 2 STEP 1) ORDER BY ALL;
SELECT 'with fill where alias', a, b FROM (SELECT startsWith(toString(number), '1') AS a, startsWith(toString(number), '1') IS TRUE AS b FROM numbers(3) WHERE b OR number = 0 ORDER BY a WITH FILL FROM 0 TO 3 STEP 1) ORDER BY ALL;

DROP TABLE t;
DROP TABLE m;
DROP TABLE e_pk;
DROP TABLE e_pk2;
DROP TABLE e_part;
DROP TABLE e_mm;
DROP TABLE e_bf;
DROP TABLE e_and;
DROP TABLE e_mod;
DROP TABLE e_tz;
DROP TABLE e_tz_mm;
