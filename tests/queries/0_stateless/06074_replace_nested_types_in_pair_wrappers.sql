-- `replaceNestedTypesInPair` (src/DataTypes/transformTypesRecursively.cpp) walks two types of the same
-- shape side by side and relabels the leaves of the first one with the leaves of the second, or refuses.
-- The expected behaviour is specified by the comment blocks on `replaceNestedTypesInPairImpl` and by its
-- two callers: `JoinCommon::compareBoolKeysAsUInt8` (src/Interpreters/JoinUtils.cpp), which compares a
-- `Bool` JOIN key as `UInt8` when the other key is not `Bool`, and `adoptDateTimeLeafTimezones`
-- (src/Storages/MergeTree/KeyCondition.cpp), which hands a deterministic key transform the leaf types it
-- was built against.
--
-- Every query asserts how many rows the comparison matches. `Map(String, Bool)` and
-- `Map(String, SimpleAggregateFunction(anyLast, UInt8))` below are two names for `Map(String, UInt8)`:
-- the pairs differ only in what `equals` ignores, which is what the walk is for. A `Bool` comparison
-- rounds a `2` to `true` where a `UInt8` one does not, so a pair of queries differing only in that value
-- says which of the two types the comparison ended up on, and therefore what the walk returned.

SET allow_suspicious_variant_types = 1;
SET use_query_condition_cache = 0;

-- A custom name sits on a level that has children: the common type of the two keys keeps `Point` from the
-- left key, while the right key spells the same tuple out. Rebuilding cannot keep the name, so the level
-- is handed back whole, and only after its children clear. The `Bool` map value beside it is what makes
-- that visible: it is the leaf the walk replaces, so the keys of a pair that clears are compared as
-- `Map(String, UInt8)`, while a pair refused at the custom-name level drops the whole replacement and
-- leaves the comparison on the common type's `Map(String, Bool)`. `point_two` is what separates them: as
-- `UInt8` the right-hand `2` is not the left-hand `true`, while a `Map(String, Bool)` comparison casts
-- the `2` to `true` and matches, so a refusal here would turn `point_two` from 0 into 1.
-- The `UInt8`/`Int64` element is what keeps the two key types from being `equals`-equal, which is where
-- `JoinStepLogical` stops before it asks for a common type at all.
SELECT 'point', count() FROM
    (SELECT CAST(((1.0, 2.0), map('a', true), 3), 'Tuple(Point, Map(String, Bool), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(((1.0, 2.0), map('a', 1), 3), 'Tuple(Tuple(Float64, Float64), Map(String, UInt8), Int64)') AS k) AS t2 ON t1.k = t2.k;
SELECT 'point_two', count() FROM
    (SELECT CAST(((1.0, 2.0), map('a', true), 3), 'Tuple(Point, Map(String, Bool), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(((1.0, 2.0), map('a', 2), 3), 'Tuple(Tuple(Float64, Float64), Map(String, UInt8), Int64)') AS k) AS t2 ON t1.k = t2.k;

-- A `Bool` map value against a `UInt8` one: the walk descends into `Map` and rebuilds it around the
-- replaced value type, so the two keys are compared as `Map(String, UInt8)`. The second query is what
-- pins that down: the common type of the two keys is `Map(String, Bool)`, so a comparison left on it
-- would cast the `2` to `true` and match the `true` on the left. Compared as `UInt8`, `2` is not `1`.
SELECT 'map', count() FROM
    (SELECT CAST((map('a', true), 3), 'Tuple(Map(String, Bool), UInt8)') AS k) AS t1
    JOIN (SELECT CAST((map('a', 1), 3), 'Tuple(Map(String, UInt8), Int64)') AS k) AS t2 ON t1.k = t2.k;
SELECT 'map_two', count() FROM
    (SELECT CAST((map('a', true), 3), 'Tuple(Map(String, Bool), UInt8)') AS k) AS t1
    JOIN (SELECT CAST((map('a', 2), 3), 'Tuple(Map(String, UInt8), Int64)') AS k) AS t2 ON t1.k = t2.k;

-- The same replacement one level deeper, inside a `Variant` alternative held by a `JSON` typed path -
-- a path is walked into only for the common type of a JOIN key pair. The alternatives carry values
-- here: the relabeled `Map` alternative keeps its payload under its own discriminator (`variant_map`
-- matches, and `variant_map_two` does not, where a comparison left on the common `Map(String, Bool)`
-- would have matched), and the `UUID` alternative the walk does not touch is still read as a `UUID`
-- (`variant_uuid` matches), so neither alternative was dropped, renamed into the other, or reordered.
-- A pair whose relabel would need a reordering cannot be built: a sibling alternative sorting between
-- `Map(String, Bool)` and `Map(String, UInt8)`, say `Map(String, Int64)`, leaves the two `Variant`s
-- without a positionally matching alternative, and the query fails with NO_COMMON_TYPE before the walk.
SELECT 'variant_map', count() FROM
    (SELECT CAST(('{"a": {"x": true}}', 3), 'Tuple(JSON(a Variant(Map(String, Bool), UUID)), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(('{"a": {"x": 1}}', 3), 'Tuple(JSON(a Variant(Map(String, UInt8), UUID)), Int64)') AS k) AS t2 ON t1.k = t2.k;
SELECT 'variant_map_two', count() FROM
    (SELECT CAST(('{"a": {"x": true}}', 3), 'Tuple(JSON(a Variant(Map(String, Bool), UUID)), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(('{"a": {"x": 2}}', 3), 'Tuple(JSON(a Variant(Map(String, UInt8), UUID)), Int64)') AS k) AS t2 ON t1.k = t2.k;
SELECT 'variant_uuid', count() FROM
    (SELECT CAST(('{"a": "61f0c404-5cb3-11e7-907b-a6006ad3dba0"}', 3), 'Tuple(JSON(a Variant(Map(String, Bool), UUID)), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(('{"a": "61f0c404-5cb3-11e7-907b-a6006ad3dba0"}', 3), 'Tuple(JSON(a Variant(Map(String, UInt8), UUID)), Int64)') AS k) AS t2 ON t1.k = t2.k;

-- Here the replacement would spell two alternatives of the same `Variant` the same way, leaving the
-- values of one of them without an unambiguous discriminator, so the walk is refused.
SELECT 'variant_collision', count() FROM
    (SELECT CAST(('{}', 3), 'Tuple(JSON(a Variant(Map(String, Bool), Map(String, UInt8), UUID)), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(('{}', 3), 'Tuple(JSON(a Variant(Map(String, SimpleAggregateFunction(anyLast, UInt8)), Map(String, UInt8), UUID)), Int64)') AS k) AS t2 ON t1.k = t2.k;

-- A refusal propagates: the collision above now sits under an alternative of an outer `Variant`, which
-- declines as a whole rather than keeping a half-rewritten alternative.
SELECT 'variant_nested', count() FROM
    (SELECT CAST(('{}', 3), 'Tuple(JSON(a Variant(Tuple(Variant(Map(String, Bool), Map(String, UInt8), UUID)), UUID)), UInt8)') AS k) AS t1
    JOIN (SELECT CAST(('{}', 3), 'Tuple(JSON(a Variant(Tuple(Variant(Map(String, SimpleAggregateFunction(anyLast, UInt8)), Map(String, UInt8), UUID)), UUID)), Int64)') AS k) AS t2 ON t1.k = t2.k;

-- The other caller: the key is `d::String`, so the constant is pushed through that transform before it is
-- compared with the key space. The constant's `Array(LowCardinality(FixedString(3)))` and the column's
-- `Array(LowCardinality(String))` agree on both wrappers but not on the leaf, so the transform cannot be
-- handed the constant's type and the comparison stays on the column's own type. Asked with and without
-- the primary key, the answer is the same row.
DROP TABLE IF EXISTS t_lc;
CREATE TABLE t_lc (d Array(LowCardinality(String))) ENGINE = MergeTree ORDER BY d::String
    SETTINGS index_granularity = 1;
INSERT INTO t_lc VALUES (['aaa']), (['bbb']);
SELECT 'lowcardinality', count() FROM t_lc WHERE d = CAST(['aaa'], 'Array(LowCardinality(FixedString(3)))');
SELECT 'lowcardinality_no_key', count() FROM t_lc WHERE d = CAST(['aaa'], 'Array(LowCardinality(FixedString(3)))')
    SETTINGS use_primary_key = 0;
DROP TABLE t_lc;

-- The same caller with a shape the two sides do not share at all: the `IN` set holds one
-- `Array(Tuple(UInt8, UInt8))` element, while the key transform reads an `Array(String)` column. The
-- `Array` wrapper is walked into, and below it a `Tuple` is not another name for a `String`, so the pair
-- is refused at that level instead of handing the transform a type it was not built against. The element
-- is cast into the column's type instead, where it spells the string the row holds.
DROP TABLE IF EXISTS t_arr;
CREATE TABLE t_arr (arr Array(String)) ENGINE = MergeTree ORDER BY cityHash64(arr)
    SETTINGS index_granularity = 1;
INSERT INTO t_arr VALUES (['(1,2)']), (['(3,4)']);
SELECT 'array_tuple', count() FROM t_arr WHERE arr IN (SELECT CAST([(1, 2)], 'Array(Tuple(UInt8, UInt8))'));
SELECT 'array_tuple_no_key', count() FROM t_arr WHERE arr IN (SELECT CAST([(1, 2)], 'Array(Tuple(UInt8, UInt8))'))
    SETTINGS use_primary_key = 0;
DROP TABLE t_arr;
