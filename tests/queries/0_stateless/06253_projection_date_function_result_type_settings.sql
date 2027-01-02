-- A projection over a function whose result type depends on a setting is calculated with the server's values of the
-- setting, whatever the settings of the INSERT; a query whose settings give another result type does not use it.

DROP TABLE IF EXISTS t_interval;
DROP TABLE IF EXISTS t_interval_alter;
DROP TABLE IF EXISTS t_date_trunc;
DROP TABLE IF EXISTS t_start_of_hour;
DROP TABLE IF EXISTS t_array_count;
DROP TABLE IF EXISTS t_geo_distance;
DROP TABLE IF EXISTS t_json_value;
DROP TABLE IF EXISTS t_json_where;
DROP TABLE IF EXISTS t_json_where_agg;
DROP TABLE IF EXISTS t_json_dynamic;
DROP TABLE IF EXISTS t_nested;
DROP TABLE IF EXISTS t_if_numeric;
DROP TABLE IF EXISTS t_if_strings;
DROP TABLE IF EXISTS t_tuple_element;
DROP TABLE IF EXISTS t_least_greatest;
DROP TABLE IF EXISTS t_if_tuple;
DROP TABLE IF EXISTS t_minmax_count;

SELECT 'toStartOfInterval, INSERT with another value';

CREATE TABLE t_interval
(
    dt DateTime64(3, 'UTC'),
    v UInt64,
    PROJECTION p (SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS b, sum(v) GROUP BY b)
)
ENGINE = MergeTree ORDER BY dt SETTINGS materialize_projections_on_insert = 1;
SYSTEM STOP MERGES t_interval;

INSERT INTO t_interval SETTINGS to_start_of_interval_preserves_argument_type = 0
VALUES ('2022-12-12 12:00:00', 1), ('2022-12-12 12:03:00', 2), ('2022-12-12 12:07:00', 4);
INSERT INTO t_interval SETTINGS compatibility = '25.4' VALUES ('2022-12-12 12:09:00', 8);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_interval' AND active AND column_position = 1;
SELECT count(), sum(parent_rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_interval' AND name = 'p' AND active;

SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS b, toTypeName(b), sum(v) FROM t_interval GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, to_start_of_interval_preserves_argument_type = 1,
    function_date_trunc_return_type_behavior = 0, enable_extended_results_for_datetime_functions = 0;

SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS b, toTypeName(b), sum(v) FROM t_interval GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 0, to_start_of_interval_preserves_argument_type = 0,
    function_date_trunc_return_type_behavior = 0, enable_extended_results_for_datetime_functions = 0;

SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS b, sum(v) FROM t_interval GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, to_start_of_interval_preserves_argument_type = 0,
    function_date_trunc_return_type_behavior = 0, enable_extended_results_for_datetime_functions = 0; -- { serverError PROJECTION_NOT_USED }

SELECT 'toStartOfInterval, defined with another value';

CREATE TABLE t_interval_alter (dt DateTime64(3, 'UTC'), v UInt64)
ENGINE = MergeTree ORDER BY dt SETTINGS materialize_projections_on_insert = 1;

ALTER TABLE t_interval_alter ADD PROJECTION p (SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS b, sum(v) GROUP BY b)
SETTINGS to_start_of_interval_preserves_argument_type = 0;

INSERT INTO t_interval_alter VALUES ('2022-12-12 12:00:00', 1), ('2022-12-12 12:03:00', 2), ('2022-12-12 12:07:00', 4);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_interval_alter' AND active AND column_position = 1;

SELECT toStartOfInterval(dt, INTERVAL 300 SECOND) AS b, toTypeName(b), sum(v) FROM t_interval_alter GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, to_start_of_interval_preserves_argument_type = 1,
    function_date_trunc_return_type_behavior = 0, enable_extended_results_for_datetime_functions = 0;

SELECT 'dateTrunc, INSERT with another value';

CREATE TABLE t_date_trunc
(
    dt DateTime64(3, 'UTC'),
    v UInt64,
    PROJECTION p (SELECT dateTrunc('hour', dt) AS b, sum(v) GROUP BY b)
)
ENGINE = MergeTree ORDER BY dt SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_date_trunc SETTINGS function_date_trunc_return_type_behavior = 1
VALUES ('2022-12-12 12:00:00', 1), ('2022-12-12 12:30:00', 2), ('2022-12-12 13:10:00', 4);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_date_trunc' AND active AND column_position = 1;

SELECT dateTrunc('hour', dt) AS b, toTypeName(b), sum(v) FROM t_date_trunc GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, to_start_of_interval_preserves_argument_type = 1,
    function_date_trunc_return_type_behavior = 0, enable_extended_results_for_datetime_functions = 0;

SELECT 'toStartOfHour, INSERT with another value';

CREATE TABLE t_start_of_hour
(
    dt DateTime64(3, 'UTC'),
    v UInt64,
    PROJECTION p (SELECT toStartOfHour(dt) AS b, sum(v) GROUP BY b)
)
ENGINE = MergeTree ORDER BY dt SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_start_of_hour SETTINGS enable_extended_results_for_datetime_functions = 1
VALUES ('2022-12-12 12:00:00', 1), ('2022-12-12 12:30:00', 2), ('2022-12-12 13:10:00', 4);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_start_of_hour' AND active AND column_position = 1;

SELECT toStartOfHour(dt) AS b, toTypeName(b), sum(v) FROM t_start_of_hour GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, to_start_of_interval_preserves_argument_type = 1,
    function_date_trunc_return_type_behavior = 0, enable_extended_results_for_datetime_functions = 0;

SELECT 'arrayCount, INSERT with another value';

CREATE TABLE t_array_count
(
    a Array(UInt8),
    v UInt64,
    PROJECTION p (SELECT arrayCount(a) AS c, sum(v) GROUP BY c)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_array_count SETTINGS array_count_legacy_uint32_result = 1 VALUES ([1, 0, 1], 1), ([1], 2), ([0], 4);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_array_count' AND active AND column_position = 1;

SELECT arrayCount(a) AS c, toTypeName(c), sum(v) FROM t_array_count GROUP BY c ORDER BY c
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, array_count_legacy_uint32_result = 0;

SELECT 'greatCircleDistance, INSERT with another value';

CREATE TABLE t_geo_distance
(
    lon1 Float64,
    lat1 Float64,
    lon2 Float64,
    lat2 Float64,
    v UInt64,
    PROJECTION p (SELECT greatCircleDistance(lon1, lat1, lon2, lat2) AS c, sum(v) GROUP BY c)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_geo_distance SETTINGS geo_distance_returns_float64_on_float64_arguments = 0
VALUES (0, 0, 0, 0, 1), (0, 0, 0, 0, 2), (0, 0, 0, 0, 4);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_geo_distance' AND active AND column_position = 1;

SELECT greatCircleDistance(lon1, lat1, lon2, lat2) AS c, toTypeName(c), sum(v) FROM t_geo_distance GROUP BY c ORDER BY c
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, geo_distance_returns_float64_on_float64_arguments = 1;

SELECT 'JSON_VALUE, INSERT with another value';

CREATE TABLE t_json_value
(
    s String,
    v UInt64,
    PROJECTION p (SELECT JSON_VALUE(s, '$.a') AS c, sum(v) GROUP BY c)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_json_value SETTINGS function_json_value_return_type_allow_nullable = 1
VALUES ('{"a":"x"}', 1), ('{"a":"x"}', 2), ('{"a":"y"}', 4);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_json_value' AND active AND column_position = 1;

SELECT JSON_VALUE(s, '$.a') AS c, toTypeName(c), sum(v) FROM t_json_value GROUP BY c ORDER BY c
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, function_json_value_return_type_allow_nullable = 0;

SELECT 'JSON_VALUE in the WHERE of a normal projection, INSERT with another value';

CREATE TABLE t_json_where
(
    s String,
    v UInt64,
    PROJECTION p (SELECT * WHERE JSON_VALUE(s, '$.a') = 'x' OR JSON_VALUE(s, '$.a') IS NULL ORDER BY v)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_json_where SETTINGS function_json_value_return_type_allow_nullable = 1
VALUES ('{"a":"x"}', 1), ('{"b":"z"}', 2), ('{"a":"y"}', 4);

SELECT count(), sum(rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_json_where' AND name = 'p' AND active;

SELECT 'JSON_VALUE in the WHERE of an aggregate projection, INSERT with another value';

CREATE TABLE t_json_where_agg
(
    s String,
    v UInt64,
    PROJECTION p (SELECT s, sum(v) WHERE JSON_VALUE(s, '$.a') = 'x' OR JSON_VALUE(s, '$.a') IS NULL GROUP BY s)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_json_where_agg SETTINGS function_json_value_return_type_allow_nullable = 1
VALUES ('{"a":"x"}', 1), ('{"b":"z"}', 2), ('{"a":"y"}', 4);

SELECT count(), sum(rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_json_where_agg' AND name = 'p' AND active;

SELECT 'JSON_VALUE of a Dynamic column in an aggregate projection, INSERT with another value';

CREATE TABLE t_json_dynamic
(
    d Dynamic,
    v UInt64,
    PROJECTION p (SELECT JSON_VALUE(d, '$.a') AS c, sum(v) GROUP BY c)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_json_dynamic SETTINGS function_json_value_return_type_allow_nullable = 1
SELECT d, v FROM values('d String, v UInt64', ('{"a":"x"}', 1), ('{"b":"z"}', 2), ('{"b":"w"}', 4));

SELECT DISTINCT dynamicType(d) FROM t_json_dynamic;
SELECT count(), sum(rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_json_dynamic' AND name = 'p' AND active;

SELECT JSON_VALUE(d, '$.a') AS c, sum(v) FROM t_json_dynamic GROUP BY c ORDER BY c
SETTINGS optimize_use_projections = 0, function_json_value_return_type_allow_nullable = 0;

SELECT JSON_VALUE(d, '$.a') AS c, sum(v) FROM t_json_dynamic GROUP BY c ORDER BY c
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, function_json_value_return_type_allow_nullable = 0;

SELECT 'toUnixTimestamp64Milli of toStartOfInterval, INSERT with another value';

CREATE TABLE t_nested
(
    dt DateTime64(3, 'UTC'),
    v UInt64,
    PROJECTION p (SELECT toUnixTimestamp64Milli(toStartOfInterval(dt, INTERVAL 300 SECOND)) AS b, sum(v) GROUP BY b)
)
ENGINE = MergeTree ORDER BY dt SETTINGS materialize_projections_on_insert = 1;

INSERT INTO t_nested SETTINGS to_start_of_interval_preserves_argument_type = 0
VALUES ('2022-12-12 12:00:00', 1), ('2022-12-12 12:03:00', 2), ('2022-12-12 12:07:00', 4);

SELECT count(), sum(parent_rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_nested' AND name = 'p' AND active;

SELECT toUnixTimestamp64Milli(toStartOfInterval(dt, INTERVAL 300 SECOND)) AS b, sum(v) FROM t_nested GROUP BY b ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, to_start_of_interval_preserves_argument_type = 1;

SELECT 'if of Int64 and Float64 in a normal projection, INSERT with another value';

CREATE TABLE t_if_numeric
(
    c UInt8,
    x Int64,
    y Float64,
    PROJECTION p (SELECT if(c, x, y) AS k WHERE x > 0 ORDER BY c)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;
SYSTEM STOP MERGES t_if_numeric;

INSERT INTO t_if_numeric SETTINGS allow_lossy_numeric_supertype = 1 VALUES (1, 1, 2);
INSERT INTO t_if_numeric SETTINGS use_variant_as_common_type = 0 VALUES (0, 3, 4.5);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_if_numeric' AND active AND column NOT IN ('c', 'x', 'y');
SELECT count(), sum(rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_if_numeric' AND name = 'p' AND active;

SELECT 'if of constant strings, INSERT with another value';

CREATE TABLE t_if_strings
(
    c UInt8,
    v UInt64,
    PROJECTION p (SELECT if(c, 'a', 'b') AS k, sum(v) GROUP BY k)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;
SYSTEM STOP MERGES t_if_strings;

INSERT INTO t_if_strings SETTINGS optimize_if_transform_const_strings_to_lowcardinality = 0 VALUES (1, 1), (0, 2);
INSERT INTO t_if_strings SETTINGS optimize_if_transform_strings_to_enum = 1 VALUES (1, 4);
INSERT INTO t_if_strings SETTINGS compatibility = '26.11' VALUES (0, 8);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_if_strings' AND active AND column_position = 1;
SELECT count(), sum(parent_rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_if_strings' AND name = 'p' AND active;

SELECT if(c, 'a', 'b') AS k, toTypeName(k), sum(v) FROM t_if_strings GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, optimize_if_transform_const_strings_to_lowcardinality = 1,
    optimize_if_transform_strings_to_enum = 0;

SELECT 'tupleElement with a default, INSERT with another value';

CREATE TABLE t_tuple_element
(
    x UInt64,
    PROJECTION p (SELECT tupleElement(tuple(x), 'x', toString(x)) AS k, count() GROUP BY k)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;
SYSTEM STOP MERGES t_tuple_element;

INSERT INTO t_tuple_element SETTINGS enable_named_columns_in_function_tuple = 1 VALUES (1), (2);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_tuple_element' AND active AND column_position = 1;
SELECT count(), sum(parent_rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_tuple_element' AND name = 'p' AND active;

SELECT tupleElement(tuple(x), 'x', toString(x)) AS k, toTypeName(k), count() FROM t_tuple_element GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_named_columns_in_function_tuple = 0;

SELECT 'least and greatest of NULL in a normal projection, INSERT with another value';

CREATE TABLE t_least_greatest
(
    x UInt64,
    PROJECTION p (SELECT least(x, NULL) AS l, greatest(x, NULL) AS g WHERE x > 0 ORDER BY x)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS materialize_projections_on_insert = 1;
SYSTEM STOP MERGES t_least_greatest;

INSERT INTO t_least_greatest SETTINGS least_greatest_legacy_null_behavior = 1 VALUES (1), (2);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_least_greatest' AND active AND column != 'x' ORDER BY column;
SELECT count(), sum(rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_least_greatest' AND name = 'p' AND active;

SELECT 'if of tuples in a normal projection, INSERT with another value';

CREATE TABLE t_if_tuple
(
    n UInt64,
    PROJECTION p (SELECT n, if(n % 2 = 0, (n, toUInt8(1)), (n, 'x')) AS v WHERE n >= 0 ORDER BY n)
)
ENGINE = MergeTree ORDER BY n SETTINGS materialize_projections_on_insert = 1;
SYSTEM STOP MERGES t_if_tuple;

INSERT INTO t_if_tuple SETTINGS use_variant_as_common_type_for_tuple_elements = 0 VALUES (0), (1);
INSERT INTO t_if_tuple SETTINGS compatibility = '26.12' VALUES (2);

SELECT DISTINCT name, column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 't_if_tuple' AND active AND column != 'n';
SELECT count(), sum(rows) FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_if_tuple' AND name = 'p' AND active;

SELECT 'implicit minmax_count projection, read with another value';

CREATE TABLE t_minmax_count (dt DateTime64(3, 'UTC')) ENGINE = MergeTree ORDER BY toStartOfInterval(dt, INTERVAL 1 HOUR);
INSERT INTO t_minmax_count VALUES ('2022-12-12 12:00:00'), ('2022-12-12 14:30:00');

SELECT min(toStartOfInterval(dt, INTERVAL 1 HOUR)) AS a, max(toStartOfInterval(dt, INTERVAL 1 HOUR)), toTypeName(a), count()
FROM t_minmax_count SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection = 1,
    to_start_of_interval_preserves_argument_type = 1;

SELECT min(toStartOfInterval(dt, INTERVAL 1 HOUR)) AS a, max(toStartOfInterval(dt, INTERVAL 1 HOUR)), toTypeName(a), count()
FROM t_minmax_count SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, to_start_of_interval_preserves_argument_type = 0;

SELECT min(toStartOfInterval(dt, INTERVAL 1 HOUR)) FROM t_minmax_count
SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1, force_optimize_projection = 1,
    to_start_of_interval_preserves_argument_type = 0; -- { serverError PROJECTION_NOT_USED }

DROP TABLE t_interval;
DROP TABLE t_interval_alter;
DROP TABLE t_date_trunc;
DROP TABLE t_start_of_hour;
DROP TABLE t_array_count;
DROP TABLE t_geo_distance;
DROP TABLE t_json_value;
DROP TABLE t_json_where;
DROP TABLE t_json_where_agg;
DROP TABLE t_json_dynamic;
DROP TABLE t_nested;
DROP TABLE t_if_numeric;
DROP TABLE t_if_strings;
DROP TABLE t_tuple_element;
DROP TABLE t_least_greatest;
DROP TABLE t_if_tuple;
DROP TABLE t_minmax_count;
