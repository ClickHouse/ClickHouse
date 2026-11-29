-- Two date-time values that hold the same number but carry different time zones are different
-- expressions: a date or time function reads the time zone from its argument, so it returns a
-- different result for each of them. No optimization may substitute one for the other.
-- Epoch 0 is hour 0 in UTC and hour 9 in Asia/Tokyo.

SET enable_analyzer = 1;
-- CI may inject 1: reading in parallel replicas refuses a projection and reshapes the plans asserted below.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS tz_identity;
CREATE TABLE tz_identity (x UInt32) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tz_identity VALUES (0);

-- Both predicates hold, so their conjunction holds. All three values are printed so that the row
-- is self-checking.
SELECT
    'and of two true terms',
    toHour(toDateTime(0, 'UTC') + x) = 0,
    toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9,
    (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

-- The second term is false, so the conjunction is false.
SELECT 'and of a true and a false term',
    (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) = 0)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

SELECT 'and of two ranges',
    (toHour(toDateTime(0, 'UTC') + x) < 5) AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) > 5)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

SELECT 'and of an equality and an inequality',
    (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) != 0)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

-- A chain of inequalities long enough to be rewritten into a single NOT IN. The middle term is
-- false, so the chain is false.
SELECT 'chain of inequalities',
    (toHour(toDateTime(0, 'UTC') + x) != 5)
    AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) != 9)
    AND (toHour(toDateTime(0, 'UTC') + x) != 7)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_min_inequality_conjunction_chain_length = 3;

-- Three terms in one zone are one chain and become one NOT IN. The same three across two zones are
-- two shorter chains, so neither reaches the length that is rewritten.
SELECT 'chain of inequalities in one zone is rewritten', count() FROM (
    EXPLAIN QUERY TREE
    SELECT (toHour(toDateTime(0, 'UTC') + x) != 5)
        AND (toHour(toDateTime(0, 'UTC') + x) != 9)
        AND (toHour(toDateTime(0, 'UTC') + x) != 7)
    FROM (SELECT materialize(0)::UInt32 AS x)
    SETTINGS optimize_min_inequality_conjunction_chain_length = 3
) WHERE explain ILIKE '%notIn%';

SELECT 'chain of inequalities across zones is not rewritten', count() FROM (
    EXPLAIN QUERY TREE
    SELECT (toHour(toDateTime(0, 'UTC') + x) != 5)
        AND (toHour(toDateTime(0, 'Asia/Tokyo') + x) != 9)
        AND (toHour(toDateTime(0, 'UTC') + x) != 7)
    FROM (SELECT materialize(0)::UInt32 AS x)
    SETTINGS optimize_min_inequality_conjunction_chain_length = 3
) WHERE explain ILIKE '%notIn%';

SELECT 'and of two true terms, sub-second precision',
    (toHour(toDateTime64(0, 3, 'UTC') + x) = 0) AND (toHour(toDateTime64(0, 3, 'Asia/Tokyo') + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

-- The time zone is part of the type, so it still tells the two apart when the type is nested.
SELECT 'time zone inside a tuple',
    (toHour(tuple(toDateTime(0, 'UTC'), 1).1 + x) = 0)
    AND (toHour(tuple(toDateTime(0, 'Asia/Tokyo'), 1).1 + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

-- The reported form: both predicates hold for the stored row, so the row must survive the WHERE.
-- No settings are pinned, because the answer does not depend on which optimization runs.
SELECT 'and of two true terms over a table', count() FROM tz_identity
WHERE toHour(toDateTime(0, 'UTC') + x) = 0 AND toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9;

-- One filter over another, which the query plan merges into a single expression.
SELECT 'filter over filter',
    count()
FROM (SELECT x FROM tz_identity WHERE toHour(toDateTime(0, 'UTC') + x) = 0)
WHERE toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9
SETTINGS query_plan_merge_expressions = 1, query_plan_merge_filters = 1;

-- The merged filter needs one `plus` per zone, so the pair below counts them. The same-zone pair
-- must collapse to one: that is what shows the count follows the merge instead of being a constant.
SELECT 'filter over filter keeps both terms', count() FROM (
    EXPLAIN actions = 1, compact = 0
    SELECT count()
    FROM (SELECT x FROM tz_identity WHERE toHour(toDateTime(0, 'UTC') + x) = 0)
    WHERE toHour(toDateTime(0, 'Asia/Tokyo') + x) = 9
    SETTINGS query_plan_merge_expressions = 1, query_plan_merge_filters = 1
) WHERE explain ILIKE '%FUNCTION plus(%';

SELECT 'filter over filter merges one term', count() FROM (
    EXPLAIN actions = 1, compact = 0
    SELECT count()
    FROM (SELECT x FROM tz_identity WHERE toHour(toDateTime(0, 'UTC') + x) = 0)
    WHERE toHour(toDateTime(0, 'UTC') + x) = 0
    SETTINGS query_plan_merge_expressions = 1, query_plan_merge_filters = 1
) WHERE explain ILIKE '%FUNCTION plus(%';

-- Two different sort keys must both survive. Ordering by hour in the two zones differs only by a
-- constant rotation, so the rows come out in the same order either way and only the plan can tell.
SELECT 'two distinct sort keys', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toHour(toDateTime(0, 'UTC') + x), toHour(toDateTime(0, 'Asia/Tokyo') + x)
) WHERE explain ILIKE '%SORT id%';

-- The same holds with no enclosing function: the two constants are themselves the two sort keys.
SELECT 'two distinct constant sort keys', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toDateTime(0, 'UTC'), toDateTime(0, 'Asia/Tokyo')
) WHERE explain ILIKE '%SORT id%';

-- The rest must behave exactly as before: an optimization that should fire still fires, and no
-- analysis that compares a node with itself starts to fail.
SELECT 'contradiction in one zone', (toHour(toDateTime(0, 'UTC') + x) = 0) AND (toHour(toDateTime(0, 'UTC') + x) = 9)
FROM (SELECT materialize(0)::UInt32 AS x)
SETTINGS optimize_redundant_comparisons = 1;

SELECT 'contradiction in one zone is folded away', count() FROM (
    EXPLAIN indexes = 1
    SELECT count() FROM tz_identity
    WHERE toHour(toDateTime(0, 'UTC') + x) = 0 AND toHour(toDateTime(0, 'UTC') + x) = 9
) WHERE explain ILIKE '%Filter column: 0%';

SELECT 'repeated sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toHour(toDateTime(0, 'UTC') + x), toHour(toDateTime(0, 'UTC') + x)
) WHERE explain ILIKE '%SORT id%';

SELECT 'group by', toHour(toDateTime(0, 'UTC') + x)
FROM (SELECT materialize(0)::UInt32 AS x)
GROUP BY toHour(toDateTime(0, 'UTC') + x);

SELECT 'group by then order by', toHour(toDateTime(0, 'UTC') + x)
FROM (SELECT materialize(0)::UInt32 AS x)
GROUP BY toHour(toDateTime(0, 'UTC') + x)
ORDER BY toHour(toDateTime(0, 'UTC') + x);

SELECT 'array join', toHour(a)
FROM (SELECT [toDateTime(0, 'UTC'), toDateTime(0, 'UTC')] AS arr)
ARRAY JOIN arr AS a;

DROP TABLE tz_identity;

-- An aggregate projection is matched against the query by comparing the two expression trees, which
-- is a third place the zone has to survive. A separate table keeps the projection out of the cases
-- above.
DROP TABLE IF EXISTS tz_projection;
CREATE TABLE tz_projection (x UInt32,
    PROJECTION pr_utc_hour (SELECT toHour(toDateTime(0, 'UTC') + x), count()
                            GROUP BY toHour(toDateTime(0, 'UTC') + x)))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tz_projection VALUES (0);

SELECT 'aggregate projection in another zone',
    toHour(toDateTime(0, 'Asia/Tokyo') + x), count()
FROM tz_projection
GROUP BY toHour(toDateTime(0, 'Asia/Tokyo') + x)
SETTINGS optimize_use_projections = 1;

SELECT 'aggregate projection is not read in another zone', count() FROM (
    EXPLAIN
    SELECT toHour(toDateTime(0, 'Asia/Tokyo') + x), count()
    FROM tz_projection
    GROUP BY toHour(toDateTime(0, 'Asia/Tokyo') + x)
    SETTINGS optimize_use_projections = 1
) WHERE explain ILIKE '%ReadFromMergeTree (pr_utc_hour)%';

SELECT 'aggregate projection is still read in its own zone', count() FROM (
    EXPLAIN
    SELECT toHour(toDateTime(0, 'UTC') + x), count()
    FROM tz_projection
    GROUP BY toHour(toDateTime(0, 'UTC') + x)
    SETTINGS optimize_use_projections = 1
) WHERE explain ILIKE '%ReadFromMergeTree (pr_utc_hour)%';

-- A projection keyed on one zone answers a query that omits the zone only while the session resolves
-- to that same zone. The stored hour is the hour of the projection's zone, not of the session's.
SELECT 'omitted zone against a projection on another zone', toHour(toDateTime(0) + x), count()
FROM tz_projection GROUP BY toHour(toDateTime(0) + x)
SETTINGS optimize_use_projections = 1, session_timezone = 'Asia/Tokyo';

SELECT 'omitted zone against a projection on that same zone', toHour(toDateTime(0) + x), count()
FROM tz_projection GROUP BY toHour(toDateTime(0) + x)
SETTINGS optimize_use_projections = 1, session_timezone = 'UTC';

SELECT 'omitted zone is still read from the projection on that same zone', count() FROM (
    EXPLAIN
    SELECT toHour(toDateTime(0) + x), count()
    FROM tz_projection
    GROUP BY toHour(toDateTime(0) + x)
    SETTINGS optimize_use_projections = 1
) WHERE explain ILIKE '%ReadFromMergeTree (pr_utc_hour)%'
SETTINGS optimize_use_projections = 1, session_timezone = 'UTC';

DROP TABLE tz_projection;

-- A `Dynamic` value holds its own type, time zone included, which projection matching and reading in
-- order compare as well. Hours 0 and 20 in UTC are hours 9 and 5 in Asia/Tokyo.
DROP TABLE IF EXISTS tz_dynamic;
CREATE TABLE tz_dynamic (x UInt32,
    PROJECTION pr_utc_hour (SELECT toHour(toDateTime(0, 'UTC')::Dynamic + x), count()
                            GROUP BY toHour(toDateTime(0, 'UTC')::Dynamic + x)))
ENGINE = MergeTree ORDER BY toHour(toDateTime(0, 'UTC')::Dynamic + x)
SETTINGS allow_nullable_key = 1;
INSERT INTO tz_dynamic VALUES (0), (72000);

SELECT 'Dynamic aggregate projection in another zone', toHour(toDateTime(0, 'Asia/Tokyo')::Dynamic + x) AS h, count()
FROM tz_dynamic GROUP BY h ORDER BY h
SETTINGS optimize_use_projections = 1;

SELECT 'Dynamic aggregate projection is still read in its own zone', count() FROM (
    EXPLAIN
    SELECT toHour(toDateTime(0, 'UTC')::Dynamic + x) AS h, count() FROM tz_dynamic GROUP BY h
    SETTINGS optimize_use_projections = 1
) WHERE explain ILIKE '%ReadFromMergeTree (pr_utc_hour)%';

SELECT 'Dynamic sorting key read in another zone', toHour(toDateTime(0, 'Asia/Tokyo')::Dynamic + x) AS h
FROM tz_dynamic ORDER BY h LIMIT 1
SETTINGS optimize_read_in_order = 1;

-- A sorting key that CI creates in descending order (`force_primary_key_reverse_order`) is read `InReverseOrder`.
SELECT 'Dynamic sorting key is still read in order in its own zone', count() FROM (
    EXPLAIN actions = 1
    SELECT toHour(toDateTime(0, 'UTC')::Dynamic + x) AS h FROM tz_dynamic ORDER BY h LIMIT 1
    SETTINGS optimize_read_in_order = 1
) WHERE explain ILIKE '%Read type: In%Order%';

DROP TABLE tz_dynamic;

-- So do the active member of a `Variant` and the paths of a `JSON` value: the same number is a
-- `DateTime('UTC')` in one constant and a `Bool` in the other, a `Date` in one path and a `DateTime`
-- in the other. A query on the partition key is answered by the minmax and count projection.
DROP TABLE IF EXISTS tz_variant;
CREATE TABLE tz_variant (x UInt64) ENGINE = MergeTree
PARTITION BY variantType(arrayElement([toDateTime(0, 'UTC')::Variant(DateTime('UTC'), Bool)], x))
ORDER BY variantType(arrayElement([toDateTime(0, 'UTC')::Variant(DateTime('UTC'), Bool), false::Variant(DateTime('UTC'), Bool)], x));
INSERT INTO tz_variant VALUES (1), (2);

SELECT 'Variant partition key holding another member', count() FROM tz_variant
WHERE variantType(arrayElement([false::Variant(DateTime('UTC'), Bool)], x)) = 'Bool'
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

SELECT 'Variant partition key grouped by another member', variantType(arrayElement([false::Variant(DateTime('UTC'), Bool)], x)) AS v, count()
FROM tz_variant GROUP BY v ORDER BY v
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

SELECT 'Variant partition key is still read from the projection for its own member', count() FROM (
    EXPLAIN
    SELECT variantType(arrayElement([toDateTime(0, 'UTC')::Variant(DateTime('UTC'), Bool)], x)) AS v, count() FROM tz_variant GROUP BY v
    SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1
) WHERE explain ILIKE '%_minmax_count_projection%';

SELECT 'Variant sorting key holding other members', x FROM tz_variant
ORDER BY variantType(arrayElement([false::Variant(DateTime('UTC'), Bool), toDateTime(0, 'UTC')::Variant(DateTime('UTC'), Bool)], x))
LIMIT 2
SETTINGS optimize_read_in_order = 1;

SELECT 'Variant sorting key is still read in order for its own members', count() FROM (
    EXPLAIN actions = 1
    SELECT x FROM tz_variant
    ORDER BY variantType(arrayElement([toDateTime(0, 'UTC')::Variant(DateTime('UTC'), Bool), false::Variant(DateTime('UTC'), Bool)], x))
    LIMIT 2
    SETTINGS optimize_read_in_order = 1
) WHERE explain ILIKE '%Read type: In%Order%';

DROP TABLE tz_variant;

-- A `JSON` date-time is read in the server's zone in a table key but in the session's one elsewhere,
-- so each statement pins the zone it needs (`session_timezone = ''` is the server's).
DROP TABLE IF EXISTS tz_json;
CREATE TABLE tz_json (x UInt64) ENGINE = MergeTree
PARTITION BY toString(arrayElement(['{"a":"2020-01-01"}'::JSON], x))
ORDER BY toString(arrayElement(['{"a":"2020-01-01"}'::JSON, '{"a":"1970-01-01 05:04:22"}'::JSON], x));
INSERT INTO tz_json SETTINGS session_timezone = 'UTC' VALUES (1), (2);

SELECT 'JSON partition key holding another type', count() FROM tz_json
WHERE toString(arrayElement(['{"a":"1970-01-01 05:04:22"}'::JSON], x)) = '{"a":"1970-01-01 05:04:22"}'
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, session_timezone = 'UTC';

SELECT 'JSON partition key grouped by another type', toString(arrayElement(['{"a":"1970-01-01 05:04:22"}'::JSON], x)) AS v, count()
FROM tz_json GROUP BY v ORDER BY v
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, session_timezone = 'UTC';

SELECT 'JSON partition key is still read from the projection for its own type', count() FROM (
    EXPLAIN
    SELECT toString(arrayElement(['{"a":"2020-01-01"}'::JSON], x)) AS v, count() FROM tz_json GROUP BY v
    SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1
) WHERE explain ILIKE '%_minmax_count_projection%';

SELECT 'JSON sorting key holding other types', x FROM tz_json
ORDER BY toString(arrayElement(['{"a":"1970-01-01 05:04:22"}'::JSON, '{"a":"2020-01-01"}'::JSON], x))
LIMIT 2
SETTINGS optimize_read_in_order = 1, session_timezone = 'UTC';

SELECT 'JSON sorting key is still read in order for its own types', count() FROM (
    EXPLAIN actions = 1
    SELECT x FROM tz_json
    ORDER BY toString(arrayElement(['{"a":"2020-01-01"}'::JSON, '{"a":"1970-01-01 05:04:22"}'::JSON], x))
    LIMIT 2
    SETTINGS optimize_read_in_order = 1
) WHERE explain ILIKE '%Read type: In%Order%'
SETTINGS session_timezone = '';

DROP TABLE tz_json;

-- Where a `JSON` value stores its paths is part of it too: with one dynamic path, the first key takes it.
DROP TABLE IF EXISTS tz_json_layout;
CREATE TABLE tz_json_layout (x UInt64) ENGINE = MergeTree
PARTITION BY arrayElement(JSONDynamicPaths(arrayElement(['{"a":1,"b":2}'::JSON(max_dynamic_paths=1)], x)), 1)
ORDER BY tuple();
INSERT INTO tz_json_layout VALUES (1);

SELECT 'JSON partition key storing its paths the other way', count() FROM tz_json_layout
WHERE arrayElement(JSONDynamicPaths(arrayElement(['{"b":2,"a":1}'::JSON(max_dynamic_paths=1)], x)), 1) = 'b'
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

SELECT 'JSON partition key grouped by its paths stored the other way',
    arrayElement(JSONDynamicPaths(arrayElement(['{"b":2,"a":1}'::JSON(max_dynamic_paths=1)], x)), 1) AS v, count()
FROM tz_json_layout GROUP BY v
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

SELECT 'JSON partition key is still read from the projection for its own layout', count() FROM (
    EXPLAIN
    SELECT arrayElement(JSONDynamicPaths(arrayElement(['{"a":1,"b":2}'::JSON(max_dynamic_paths=1)], x)), 1) AS v, count()
    FROM tz_json_layout GROUP BY v
    SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1
) WHERE explain ILIKE '%_minmax_count_projection%';

DROP TABLE tz_json_layout;

-- A time zone left out of the type means the session time zone, so leaving it out and spelling it out
-- are one expression. Alias, `GROUP BY` and `GROUPING` analysis report a difference here as an error
-- rather than as a slower plan, so these are the cases where telling the two apart would reject valid
-- queries. `session_timezone` is randomized in CI, so each case pins the zone it needs.
SELECT 'implicit and explicit zone under one alias', toDateTime(0) AS a, toDateTime(0, 'UTC') AS a
SETTINGS session_timezone = 'UTC';

SELECT 'implicit and explicit zone under one alias, non-UTC session', toDateTime(0) AS a, toDateTime(0, 'Asia/Tokyo') AS a
SETTINGS session_timezone = 'Asia/Tokyo';

-- One expression is also one hash key, so the two spellings collapse into a single sort key.
SELECT 'an omitted zone and that zone spelled out are one sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toDateTime(0), toDateTime(0, 'UTC')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC';

-- Two zones under one alias are two expressions, so the alias is ambiguous. Each column computes a different value.
SELECT 'two zones under one alias', toDateTime(0, 'UTC') AS a, toDateTime(0, 'Asia/Tokyo') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- The zone can sit under a wrapper, which the declared name spells out only when the type does. Both
-- spellings read the same zone, so the alias is unambiguous in every one of these.
SELECT 'implicit and explicit zone under one alias, in Nullable',
    CAST(0, 'Nullable(DateTime)') AS a, CAST(0, 'Nullable(DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC';

SELECT 'implicit and explicit zone under one alias, in Array',
    CAST([0], 'Array(DateTime)') AS a, CAST([0], 'Array(DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC';

SELECT 'implicit and explicit zone under one alias, in Map',
    CAST(map('k', 0), 'Map(String, DateTime)') AS a, CAST(map('k', 0), 'Map(String, DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC';

SELECT 'implicit and explicit zone under one alias, in LowCardinality',
    CAST(0, 'LowCardinality(DateTime)') AS a, CAST(0, 'LowCardinality(DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC', allow_suspicious_low_cardinality_types = 1;

SELECT 'implicit and explicit zone under one alias, two wrappers deep',
    CAST([0], 'Array(Nullable(DateTime))') AS a, CAST([0], 'Array(Nullable(DateTime(''UTC'')))') AS a
SETTINGS session_timezone = 'UTC';

SELECT 'implicit and explicit zone under one alias, sub-second, in Nullable',
    CAST(0, 'Nullable(DateTime64(3))') AS a, CAST(0, 'Nullable(DateTime64(3, ''UTC''))') AS a
SETTINGS session_timezone = 'UTC';

SELECT 'an omitted zone and that zone spelled out under a wrapper are one sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY CAST(0, 'Nullable(DateTime)'), CAST(0, 'Nullable(DateTime(''UTC''))')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC';

-- Two zones under a wrapper stay two expressions, and so do the same two zones in the other order.
SELECT 'two zones under one alias, in Nullable',
    CAST(0, 'Nullable(DateTime(''UTC''))') AS a, CAST(0, 'Nullable(DateTime(''Asia/Tokyo''))') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'two zones swapped inside a tuple are two sort keys', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY CAST((0, 0), 'Tuple(DateTime(''UTC''), DateTime(''Asia/Tokyo''))'),
             CAST((0, 0), 'Tuple(DateTime(''Asia/Tokyo''), DateTime(''UTC''))')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC';

-- The paths of an object are a set, so these two spellings are one type and one expression. Their
-- zones must not be read in the order the paths happen to be stored in.
SELECT 'the same object paths spelled in either order are one expression',
    CAST('{}', 'JSON(a DateTime(''UTC''), b DateTime(''Asia/Tokyo''))') AS a,
    CAST('{}', 'JSON(b DateTime(''Asia/Tokyo''), a DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC', allow_experimental_json_type = 1;

-- A declared name nested under a wrapper is still an identity of its own, on both halves of the
-- relation: `IDataType::updateHash` hashes it there, so equality has to see it there.
SELECT 'a custom name under a wrapper under one alias',
    CAST(tuple(0), 'Tuple(SimpleAggregateFunction(any, DateTime(''UTC'')))') AS a,
    CAST(tuple(0), 'Tuple(DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'a custom name under a wrapper is its own sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY CAST(tuple(0), 'Tuple(SimpleAggregateFunction(any, DateTime(''UTC'')))'),
             CAST(tuple(0), 'Tuple(DateTime(''UTC''))')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC';

-- A type that keeps its nested types to itself hides whatever zone sits inside it, so there the
-- declared name of the whole type decides. These two differ only in that hidden zone.
SELECT 'a zone out of reach under one alias',
    CAST((0, initializeAggregation('anyState', toDateTime(0))),
         'Tuple(DateTime(''UTC''), AggregateFunction(any, DateTime(''UTC'')))') AS a,
    CAST((0, initializeAggregation('anyState', toDateTime(0))),
         'Tuple(DateTime(''UTC''), AggregateFunction(any, DateTime(''Asia/Tokyo'')))') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- An `IN` set is looked up by the hash of its subquery alone, so the hash has to tell two zones apart
-- as well, a hidden one included. Each subquery matches one number: hour 0 or hour 9.
SELECT 'two zones keep their own IN sets', count() FROM numbers(10)
WHERE number IN (SELECT toUInt64(toHour(materialize(toDateTime(0, 'UTC')))) AS v)
    OR number IN (SELECT toUInt64(toHour(materialize(toDateTime(0, 'Asia/Tokyo')))) AS v);

SELECT 'two zones out of reach keep their own IN sets', count() FROM numbers(10)
WHERE number IN (SELECT toUInt64(toHour(finalizeAggregation(materialize(
        arrayReduce('argMaxState', [toDateTime(0, 'UTC')], [1]))))) AS v)
    OR number IN (SELECT toUInt64(toHour(finalizeAggregation(materialize(
        arrayReduce('argMaxState', [toDateTime(0, 'Asia/Tokyo')], [1]))))) AS v);

SELECT 'two zones inside Dynamic keep their own IN sets', count() FROM numbers(10)
WHERE number IN (SELECT toUInt64(toHour(materialize(toDateTime(0, 'UTC')::Dynamic))) AS v)
    OR number IN (SELECT toUInt64(toHour(materialize(toDateTime(0, 'Asia/Tokyo')::Dynamic))) AS v);

SELECT 'two zones inside Array(Dynamic) keep their own IN sets', count() FROM numbers(10)
WHERE number IN (SELECT arrayJoin(arrayMap(x -> toUInt64(toHour(x)), materialize([toDateTime(0, 'UTC')::Dynamic]))) AS v)
    OR number IN (SELECT arrayJoin(arrayMap(x -> toUInt64(toHour(x)), materialize([toDateTime(0, 'Asia/Tokyo')::Dynamic]))) AS v);

-- The paths of a `JSON` value are part of it as well.
SELECT 'two JSON paths keep their own IN sets', count() FROM (SELECT arrayJoin(['a', 'b']) AS str)
WHERE str IN (SELECT arrayJoin(JSONAllPaths(materialize('{"a":1}'::JSON))) AS v)
    OR str IN (SELECT arrayJoin(JSONAllPaths(materialize('{"b":1}'::JSON))) AS v);

-- The first object's paths, types and values, written one after the other, spell the second object's only path.
SELECT 'two JSON objects spelling the same bytes keep their own IN sets', count() FROM numbers(5)
WHERE number IN (SELECT length(JSONAllPaths(materialize('{"a":7161677110969590627,"b":2}'::JSON))) AS v)
    OR number IN (SELECT length(JSONAllPaths(materialize('{"aInt64ccccccccb":2}'::JSON))) AS v);

-- So is where a value is stored.
SELECT 'two JSON layouts keep their own IN sets', count() FROM (SELECT arrayJoin(['a', 'b']) AS str)
WHERE str IN (SELECT arrayJoin(JSONDynamicPaths(materialize('{"a":1,"b":2}'::JSON(max_dynamic_paths=1)))) AS v)
    OR str IN (SELECT arrayJoin(JSONDynamicPaths(materialize('{"b":2,"a":1}'::JSON(max_dynamic_paths=1)))) AS v);

SELECT 'two JSON layouts in one AND',
    (JSONDynamicPaths(materialize('{"a":1,"b":2}'::JSON(max_dynamic_paths=1))) = ['a'])
    AND (JSONDynamicPaths(materialize('{"b":2,"a":1}'::JSON(max_dynamic_paths=1))) = ['b']);

SELECT 'a Dynamic value in and out of the shared variant keeps its own IN sets', count() FROM (SELECT arrayJoin([0, 1]) AS n)
WHERE n IN (SELECT toUInt8(isDynamicElementInSharedData(materialize('a'::Dynamic(max_types=1)))) AS v)
    OR n IN (SELECT toUInt8(isDynamicElementInSharedData(materialize(arrayElement([1, 'a']::Array(Dynamic(max_types=1)), 2)))) AS v);

-- Merging the two filters into one DAG must not merge these constants either.
SELECT 'two JSON layouts in merged filters', count() FROM (
    SELECT number FROM numbers(1) WHERE JSONDynamicPaths(materialize('{"a":1,"b":2}'::JSON(max_dynamic_paths=1))) = ['a']
) WHERE JSONDynamicPaths(materialize('{"b":2,"a":1}'::JSON(max_dynamic_paths=1))) = ['b']
SETTINGS query_plan_merge_filters = 1, query_plan_merge_expressions = 1;

SELECT 'a Dynamic value in and out of the shared variant in merged filters', count() FROM (
    SELECT number FROM numbers(1) WHERE isDynamicElementInSharedData(materialize('a'::Dynamic(max_types=1))) = 0
) WHERE isDynamicElementInSharedData(materialize(arrayElement([1, 'a']::Array(Dynamic(max_types=1)), 2))) = 1
SETTINGS query_plan_merge_filters = 1, query_plan_merge_expressions = 1;

-- A column that can also hold another type does not make the value it holds another expression.
SELECT 'one Dynamic value from two columns under one alias',
    arrayElement([toUInt8(1)::Dynamic, 'a'::Dynamic], 1) AS a, toUInt8(1)::Dynamic AS a;

-- So is the member a `Variant` value is, also when the `CAST` that widened the `Variant` kept the
-- members of the column in their old order.
SELECT 'two zones inside a widened Variant keep their own IN sets', count() FROM numbers(10)
WHERE number IN (SELECT toUInt64(toHour(materialize(toDateTime(0, 'UTC')::Variant(DateTime('UTC'))::Variant(DateTime('UTC'), DateTime('Asia/Tokyo'))))) AS v)
    OR number IN (SELECT toUInt64(toHour(materialize(toDateTime(0, 'Asia/Tokyo')::Variant(DateTime('Asia/Tokyo'))::Variant(DateTime('UTC'), DateTime('Asia/Tokyo'))))) AS v)
SETTINGS allow_suspicious_variant_types = 1;

SELECT 'two members inside Tuple(Variant) keep their own IN sets', count() FROM (SELECT arrayJoin(['Date', 'UInt16']) AS str)
WHERE str IN (SELECT variantType(tupleElement(materialize(tuple(toDate(0)::Variant(Date)::Variant(Date, UInt16))), 1)) AS v)
    OR str IN (SELECT variantType(tupleElement(materialize(tuple(0::UInt16::Variant(UInt16)::Variant(Date, UInt16))), 1)) AS v);

-- A declared name is compared at its own position, so one sitting elsewhere in the type does not
-- decide for a zone: these two differ only in a zone left out and are one expression.
SELECT 'a declared name beside an omitted zone under one alias',
    CAST((true, 0), 'Tuple(Bool, DateTime)') AS a, CAST((true, 0), 'Tuple(Bool, DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC';

-- The same position, one declared name against none: still two expressions.
SELECT 'a declared name against none at one position under one alias',
    CAST((true, 0), 'Tuple(Bool, DateTime(''UTC''))') AS a,
    CAST((1, 0), 'Tuple(UInt8, DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- The same declared name at two different positions: two types, two names, two expressions. These
-- are `equals`-equal, because `equals` does not look at a declared name at all.
SELECT 'a declared name at another position under one alias',
    CAST((true, 1, 0), 'Tuple(Bool, UInt8, DateTime(''UTC''))') AS a,
    CAST((1, true, 0), 'Tuple(UInt8, Bool, DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- A type whose zone is out of reach is compared where it sits, so one carrying no zone at all does
-- not decide for a zone elsewhere: these two differ only in a zone left out.
SELECT 'a zone-free type out of reach beside an omitted zone', count() FROM (
    SELECT CAST((initializeAggregation('anyState', toUInt8(1)), 0),
                'Tuple(AggregateFunction(any, UInt8), DateTime)') AS a,
           CAST((initializeAggregation('anyState', toUInt8(1)), 0),
                'Tuple(AggregateFunction(any, UInt8), DateTime(''UTC''))') AS a
) SETTINGS session_timezone = 'UTC';

-- The paths an object skips are a set, so these two spellings are one type and one expression.
SELECT 'reversed skip paths are one expression',
    CAST('{}', 'JSON(a DateTime(''UTC''), SKIP p, SKIP q)') AS a,
    CAST('{}', 'JSON(a DateTime(''UTC''), SKIP q, SKIP p)') AS a
SETTINGS session_timezone = 'UTC', allow_experimental_json_type = 1;

-- One expression is also one hash key, which the sort keys count reads and an alias does not.
SELECT 'reversed skip paths are one sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY CAST('{}', 'JSON(a DateTime(''UTC''), SKIP p, SKIP q)'),
             CAST('{}', 'JSON(a DateTime(''UTC''), SKIP q, SKIP p)')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC', allow_experimental_json_type = 1;

-- Two different sets of paths to skip are two types, even when their sorted paths spell the same characters.
SELECT 'two skip path sets spelling the same characters keep their own IN sets', count()
FROM (SELECT arrayJoin(['JSON(SKIP a, SKIP bc)', 'JSON(SKIP ab, SKIP c)']) AS s)
WHERE s IN (SELECT dynamicType(materialize('{}'::JSON(SKIP a, SKIP bc))::Dynamic) AS v)
    OR s IN (SELECT dynamicType(materialize('{}'::JSON(SKIP ab, SKIP c))::Dynamic) AS v);

-- The same paths written in the other order are one object value, so one sort key too.
SELECT 'reversed object paths are one sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY '{"a":1,"b":2}'::JSON, '{"b":2,"a":1}'::JSON
) WHERE explain ILIKE '%SORT id%';

-- A group key spelled differently from the selected expression passes name analysis and then has no
-- column to read, which is how this shape behaves without this change too.
SELECT 'implicit and explicit zone as a group key', toHour(toDateTime(0) + x)
FROM (SELECT materialize(0)::UInt32 AS x)
GROUP BY toHour(toDateTime(0, 'UTC') + x)
SETTINGS session_timezone = 'UTC'; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }

SELECT 'implicit and explicit zone as a grouping argument', grouping(toHour(toDateTime(0) + x))
FROM (SELECT materialize(0)::UInt32 AS x)
GROUP BY toHour(toDateTime(0, 'UTC') + x)
WITH ROLLUP
SETTINGS session_timezone = 'UTC'; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }

-- The hour in another zone is a different expression, so it is not one of the group keys.
SELECT 'another zone as a group key', toHour(toDateTime(0, 'Asia/Tokyo') + x)
FROM (SELECT materialize(0)::UInt32 AS x)
GROUP BY toHour(toDateTime(0, 'UTC') + x)
SETTINGS session_timezone = 'UTC'; -- { serverError NOT_AN_AGGREGATE }

-- An omitted zone is the only difference excused: a declared name of its own is a different
-- expression, both where the two are compared and where they are used as hash keys.
SELECT 'a custom name under one alias',
    toDateTime(0, 'UTC')::SimpleAggregateFunction(any, DateTime('UTC')) AS a, toDateTime(0, 'UTC') AS a
SETTINGS session_timezone = 'UTC'; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

-- The everyday member of that class: `Bool` is `UInt8` with a name of its own, so the two spellings
-- of the number one are two expressions.
SELECT 'a declared name under one alias', true AS a, 1 AS a; -- { serverError MULTIPLE_EXPRESSIONS_FOR_ALIAS }

SELECT 'a custom name is its own sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY toDateTime(0, 'UTC')::SimpleAggregateFunction(any, DateTime('UTC')), toDateTime(0, 'UTC')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC';

SELECT 'a declared name is its own sort key', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY true, toUInt8(1)
) WHERE explain ILIKE '%SORT id%';

-- Naming a tuple's only element with the index it already carries does not change what the element
-- is, so this is one expression.
SELECT 'a tuple element named by its index under one alias',
    CAST(tuple(0), 'Tuple(`1` DateTime(''UTC''))') AS a, CAST(tuple(0), 'Tuple(DateTime(''UTC''))') AS a
SETTINGS session_timezone = 'UTC';

-- The same pair with no zone in it: the relation refines `equals` by a zone, so the element name
-- mode does not decide here either.
SELECT 'a tuple element named by its index, no zone, under one alias',
    CAST(tuple(0), 'Tuple(`1` UInt8)') AS a, CAST(tuple(0), 'Tuple(UInt8)') AS a;

-- The hash still separates that pair, because it reads the element name mode. A hash finer than the
-- comparison costs a de-duplication here and a repeated read in the query condition cache; the
-- opposite order would answer from another expression's result, so this is the direction to hold.
SELECT 'a tuple element named by its index keeps its own hash', count() FROM (
    EXPLAIN QUERY TREE
    SELECT x FROM (SELECT materialize(0)::UInt32 AS x)
    ORDER BY CAST(tuple(0), 'Tuple(`1` DateTime(''UTC''))'), CAST(tuple(0), 'Tuple(DateTime(''UTC''))')
) WHERE explain ILIKE '%SORT id%'
SETTINGS session_timezone = 'UTC';
