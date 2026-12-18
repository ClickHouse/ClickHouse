-- The JOIN runtime filter index analysis leaves a `CAST` out of the probe key only when the cast returns the
-- values unchanged, as `isIdentityCast` decides (src/Processors/QueryPlan/RuntimeFilterLookup.cpp:1608): the two
-- types are `equals` and carry the same custom name, and it is not `UInt8` -> `Bool`.
-- `enable_join_runtime_filters_index_analysis` only skips granules of the probe table (docs of the setting in
-- src/Core/Settings.cpp), so every case asserts two user-visible numbers: the row count of the join, which must
-- equal the count with the analysis switched off, and whether the analysis read fewer probe rows.
-- A wrong classification changes one of the two numbers:
--   `uint8_to_bool`: the cast the `UInt8` -> `Bool` special case rejects. Stripping it would compare the raw `u`
--     with the build value 1 and skip the granules of u = 2 and 3, whose rows do join: the count falls to 250.
--   `datetime_tz`: an identity cast between two `DateTime` that only the time zone distinguishes; they are `equals`
--     ("all types with different time zones are equal", src/DataTypes/DataTypeDateTime.cpp:34) and have no custom
--     name. The probe has no primary key, only a `bloom_filter` index, which matches the column and not a `CAST` of
--     it, so only a stripped cast skips granules: `rows_read_lower` is 1. `dt_to_dt64` is the same query on the same
--     table with a cast that is rejected (not `equals`) although it keeps every value too: kept, so its 0.
--   `point_to_point`, `ring_to_linestring`: a pair that differs only in the custom name of the target type. The
--     counts assert that both casts keep the values, the `rows_read_lower` 1 and 0 the two classifications over the
--     primary key -- but for `point_to_point` the equal type names let `isTrivialCast` (KeyCondition.cpp:864) drop
--     the cast as well, so the regression only `datetime_tz`, with its two differing names, catches alone.

SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1, join_runtime_filter_min_probe_rows = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1;
SET query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 'false';
SET enable_parallel_replicas = 0, join_algorithm = 'hash';

DROP TABLE IF EXISTS probe_bool;
DROP TABLE IF EXISTS build_uint8;
DROP TABLE IF EXISTS probe_uint8;
DROP TABLE IF EXISTS build_bool;
DROP TABLE IF EXISTS probe_point;
DROP TABLE IF EXISTS build_point;
DROP TABLE IF EXISTS probe_ring;
DROP TABLE IF EXISTS build_linestring;
DROP TABLE IF EXISTS probe_tz;
DROP TABLE IF EXISTS build_utc;
DROP TABLE IF EXISTS build_utc64;

CREATE TABLE probe_bool (b Bool) ENGINE = MergeTree ORDER BY b SETTINGS index_granularity = 1;
INSERT INTO probe_bool SELECT number % 2 = 0 FROM numbers(1000);
CREATE TABLE build_uint8 (u UInt8) ENGINE = MergeTree ORDER BY u;
INSERT INTO build_uint8 VALUES (1);

CREATE TABLE probe_uint8 (u UInt8) ENGINE = MergeTree ORDER BY u SETTINGS index_granularity = 1;
INSERT INTO probe_uint8 SELECT number % 4 FROM numbers(1000);
CREATE TABLE build_bool (b Bool) ENGINE = MergeTree ORDER BY b;
INSERT INTO build_bool VALUES (true);

CREATE TABLE probe_point (p Point) ENGINE = MergeTree ORDER BY p SETTINGS index_granularity = 1;
INSERT INTO probe_point SELECT (number % 100, number % 100) FROM numbers(1000);
CREATE TABLE build_point (p Point) ENGINE = MergeTree ORDER BY p;
INSERT INTO build_point VALUES ((7, 7)), ((42, 42));

CREATE TABLE probe_ring (r Ring) ENGINE = MergeTree ORDER BY r SETTINGS index_granularity = 1;
INSERT INTO probe_ring SELECT [(number % 50, number % 50)] FROM numbers(1000);
CREATE TABLE build_linestring (l LineString) ENGINE = MergeTree ORDER BY l;
INSERT INTO build_linestring VALUES ([(9, 9)]), ([(33, 33)]);

CREATE TABLE probe_tz (d DateTime('Asia/Istanbul'), INDEX bf d TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO probe_tz SELECT toDateTime(1700000000 + number % 100, 'Asia/Istanbul') FROM numbers(1000);
CREATE TABLE build_utc (d DateTime('UTC')) ENGINE = MergeTree ORDER BY d;
INSERT INTO build_utc VALUES (toDateTime(1700000007, 'UTC')), (toDateTime(1700000042, 'UTC'));
CREATE TABLE build_utc64 (d DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY d;
INSERT INTO build_utc64 VALUES (toDateTime64(1700000007, 3, 'UTC')), (toDateTime64(1700000042, 3, 'UTC'));

-- `Bool` is `UInt8` with a custom name, so the two types are `equals`, but only one of them is named: the cast is
-- kept. 500 of the 1000 probe rows are true and cast to the build value 1.
SELECT /* rfi_bool_to_uint8_on */ 'bool_to_uint8', count() FROM probe_bool AS p JOIN build_uint8 AS b ON CAST(p.b AS UInt8) = b.u;
SELECT /* rfi_bool_to_uint8_off */ 'bool_to_uint8_off', count() FROM probe_bool AS p JOIN build_uint8 AS b ON CAST(p.b AS UInt8) = b.u
SETTINGS enable_join_runtime_filters_index_analysis = 0;

-- The other direction is the special case that `isIdentityCast` rejects although both types are `UInt8`: this cast
-- turns 2 and 3 into true. 750 of the 1000 probe rows are not 0, so they all join the build value true.
SELECT /* rfi_uint8_to_bool_on */ 'uint8_to_bool', count() FROM probe_uint8 AS p JOIN build_bool AS b ON CAST(p.u AS Bool) = b.b;
SELECT /* rfi_uint8_to_bool_off */ 'uint8_to_bool_off', count() FROM probe_uint8 AS p JOIN build_bool AS b ON CAST(p.u AS Bool) = b.b
SETTINGS enable_join_runtime_filters_index_analysis = 0;

-- The same type on both sides, custom name included: an identity cast, left out, so the primary key is used.
-- Each of the 100 distinct points occurs 10 times, two of them are in the build side.
SELECT /* rfi_point_to_point_on */ 'point_to_point', count() FROM probe_point AS p JOIN build_point AS b ON CAST(p.p AS Point) = b.p;
SELECT /* rfi_point_to_point_off */ 'point_to_point_off', count() FROM probe_point AS p JOIN build_point AS b ON CAST(p.p AS Point) = b.p
SETTINGS enable_join_runtime_filters_index_analysis = 0;

-- `Ring` and `LineString` are both `Array(Point)` and `equals`, but their custom names differ: the cast is kept.
-- Each of the 50 distinct rings occurs 20 times, two of them are in the build side.
SELECT /* rfi_ring_to_linestring_on */ 'ring_to_linestring', count() FROM probe_ring AS p JOIN build_linestring AS b ON CAST(p.r AS LineString) = b.l;
SELECT /* rfi_ring_to_linestring_off */ 'ring_to_linestring_off', count() FROM probe_ring AS p JOIN build_linestring AS b ON CAST(p.r AS LineString) = b.l
SETTINGS enable_join_runtime_filters_index_analysis = 0;

-- An identity cast, left out, so the `bloom_filter` index of the probe can skip granules. Each of the 100 distinct
-- timestamps occurs 10 times, two of them are in the build side, which gives 20 rows for both casts below.
SELECT /* rfi_datetime_tz_on */ 'datetime_tz', count() FROM probe_tz AS p JOIN build_utc AS b ON CAST(p.d AS DateTime('UTC')) = b.d;
SELECT /* rfi_datetime_tz_off */ 'datetime_tz_off', count() FROM probe_tz AS p JOIN build_utc AS b ON CAST(p.d AS DateTime('UTC')) = b.d
SETTINGS enable_join_runtime_filters_index_analysis = 0;

-- The same table and values, but `DateTime` and `DateTime64` are not `equals`: the cast is kept and the
-- `bloom_filter` index no longer matches the key, although this cast keeps every value as well.
SELECT /* rfi_dt_to_dt64_on */ 'dt_to_dt64', count() FROM probe_tz AS p JOIN build_utc64 AS b ON CAST(p.d AS DateTime64(3, 'UTC')) = b.d;
SELECT /* rfi_dt_to_dt64_off */ 'dt_to_dt64_off', count() FROM probe_tz AS p JOIN build_utc64 AS b ON CAST(p.d AS DateTime64(3, 'UTC')) = b.d
SETTINGS enable_join_runtime_filters_index_analysis = 0;

-- Per case: did the analysis read fewer rows? Each probe table holds one row per granule, so these are granules.
SYSTEM FLUSH LOGS query_log;
SELECT cast_case, maxIf(read_rows, marker LIKE '%\_on') < minIf(read_rows, marker LIKE '%\_off') AS rows_read_lower
FROM (SELECT extract(query, 'rfi_[a-z0-9_]+') AS marker,
             replaceRegexpOne(replaceRegexpOne(marker, '^rfi_', ''), '_(on|off)$', '') AS cast_case, read_rows
      FROM system.query_log WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND marker != '')
GROUP BY cast_case
ORDER BY cast_case;

DROP TABLE probe_bool;
DROP TABLE build_uint8;
DROP TABLE probe_uint8;
DROP TABLE build_bool;
DROP TABLE probe_point;
DROP TABLE build_point;
DROP TABLE probe_ring;
DROP TABLE build_linestring;
DROP TABLE probe_tz;
DROP TABLE build_utc;
DROP TABLE build_utc64;
