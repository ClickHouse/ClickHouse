-- Tags: no-old-analyzer
-- Tag no-old-analyzer: the query plan, and with it its `ShapeHash`, is captured only by the analyzer.

-- The `ShapeHash` a captured plan carries is documented as "a hash of its steps and expressions that is equal for
-- plans that differ only in their constants" (description of the setting `log_query_plans`, src/Core/Settings.cpp).
-- `hashType` in src/Processors/QueryPlan/QueryPlanShapeHash.cpp therefore hashes the type of an expression
-- "without the parameters a literal can decide: the width of a number, the precision and scale of a `Decimal`,
-- the time zone and precision of a time, the size of a `FixedString`", while it keeps the family of the type; the
-- same holds inside a `Tuple`, whose "element names are left out", and inside an `AggregateFunction`, which is
-- hashed "without the parameters of the function, which are literals".
-- 05876 and 05979 cover the parameters of a top-level `Decimal`, time and `FixedString`. This test covers the
-- width of a `Float` and of an `Int`, the same parameters nested in a `Tuple`, and the argument type of an
-- aggregate state. Queries are grouped by the prefix of their `log_comment`.

DROP TABLE IF EXISTS t_plan_hash_numbers;

CREATE TABLE t_plan_hash_numbers (k UInt64, a UInt64, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_plan_hash_numbers SELECT number, number % 50, toString(number % 7) FROM numbers(100);

SET log_query_plans = 1;
-- A distributed plan is documented as not supported by the hash, and the randomizer turns parallel replicas on.
SET enable_parallel_replicas = 0;

-- Equal: only the width of the number the expression produces differs.

SELECT sum(CAST(a, 'Float32')) FROM t_plan_hash_numbers SETTINGS log_comment = 'same_float_width_1' FORMAT Null;
SELECT sum(CAST(a, 'Float64')) FROM t_plan_hash_numbers SETTINGS log_comment = 'same_float_width_2' FORMAT Null;

SELECT sum(CAST(a, 'Int32')) FROM t_plan_hash_numbers SETTINGS log_comment = 'same_int_width_1' FORMAT Null;
SELECT sum(CAST(a, 'Int64')) FROM t_plan_hash_numbers SETTINGS log_comment = 'same_int_width_2' FORMAT Null;

-- Equal: the parameters a literal decides are dropped from the elements of a `Tuple` as well.

SELECT tuple(CAST(a, 'Decimal(9, 2)'), toDateTime(a, 'UTC'), toDateTime64(a, 3), CAST(a, 'Time64(3)'), CAST(s, 'FixedString(4)'))
FROM t_plan_hash_numbers SETTINGS log_comment = 'same_tuple_element_parameters_1' FORMAT Null;
SELECT tuple(CAST(a, 'Decimal(18, 4)'), toDateTime(a, 'Asia/Tokyo'), toDateTime64(a, 6), CAST(a, 'Time64(6)'), CAST(s, 'FixedString(8)'))
FROM t_plan_hash_numbers SETTINGS log_comment = 'same_tuple_element_parameters_2' FORMAT Null;

-- Equal: the argument type of an aggregate state keeps its family, not its width.

SELECT initializeAggregation('sumState', CAST(a, 'Int32')) FROM t_plan_hash_numbers
SETTINGS log_comment = 'same_state_argument_width_1' FORMAT Null;
SELECT initializeAggregation('sumState', CAST(a, 'Int64')) FROM t_plan_hash_numbers
SETTINGS log_comment = 'same_state_argument_width_2' FORMAT Null;

-- Different: the family of the number is kept.

SELECT sum(CAST(a, 'Int16')) FROM t_plan_hash_numbers SETTINGS log_comment = 'different_number_family_1' FORMAT Null;
SELECT sum(CAST(a, 'Float32')) FROM t_plan_hash_numbers SETTINGS log_comment = 'different_number_family_2' FORMAT Null;

-- Different: the name of the aggregate function of a state is kept.

SELECT initializeAggregation('sumState', CAST(a, 'Int32')) FROM t_plan_hash_numbers
SETTINGS log_comment = 'different_state_function_1' FORMAT Null;
SELECT initializeAggregation('minState', CAST(a, 'Int32')) FROM t_plan_hash_numbers
SETTINGS log_comment = 'different_state_function_2' FORMAT Null;

SET log_query_plans = 0;
SYSTEM FLUSH LOGS query_log;

SELECT
    replaceRegexpOne(log_comment, '_[0-9]+$', '') AS group_name,
    count() AS queries,
    uniqExact(JSONExtractString(toJSONString(query_plan), 'ShapeHash')) AS hashes,
    countIf(NOT match(JSONExtractString(toJSONString(query_plan), 'ShapeHash'), '^[0-9a-f]{16}$')) AS malformed
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish' AND is_initial_query
  AND match(log_comment, '^(same|different)_')
GROUP BY group_name
ORDER BY group_name;

DROP TABLE t_plan_hash_numbers;
