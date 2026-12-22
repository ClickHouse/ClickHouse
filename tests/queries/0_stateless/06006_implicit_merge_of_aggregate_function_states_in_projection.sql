-- The parts of a projection store the states of the aggregate functions of its query, so the meaning of the query does not
-- depend on the setting `implicit_merge_of_aggregate_function_states` of an insert or of a query that reads the projection:
-- a state passed to the aggregate function of the same name is an ordinary value, and the states are merged with -Merge.

DROP TABLE IF EXISTS states;

CREATE TABLE states
(
    k UInt8,
    c AggregateFunction(count),
    s AggregateFunction(sum, UInt64),
    PROJECTION by_key (SELECT k, count(c), countMerge(c), sumMerge(s) GROUP BY k)
)
ENGINE = MergeTree ORDER BY tuple();

-- Every key has five rows with states.
INSERT INTO states SELECT number % 3, countState(), sumState(number) FROM numbers(100) GROUP BY number % 3, number % 5
SETTINGS implicit_merge_of_aggregate_function_states = 1;

INSERT INTO states SELECT number % 3, countState(), sumState(number) FROM numbers(100, 100) GROUP BY number % 3, number % 5
SETTINGS implicit_merge_of_aggregate_function_states = 0;

SELECT 'The columns of the projection';
SELECT column, type FROM system.projection_parts_columns
WHERE database = currentDatabase() AND table = 'states' AND active
GROUP BY ALL ORDER BY column;

SET optimize_use_projections = 1, force_optimize_projection = 1;

SELECT 'The states are merged';
SELECT k, count(c), sum(s), countMerge(c), sumMerge(s) FROM states GROUP BY k ORDER BY k
SETTINGS implicit_merge_of_aggregate_function_states = 1;

SELECT 'The states are ordinary values';
SELECT k, count(c), countMerge(c), sumMerge(s) FROM states GROUP BY k ORDER BY k
SETTINGS implicit_merge_of_aggregate_function_states = 0;

SELECT 'Without the projection';
SET force_optimize_projection = 0, optimize_use_projections = 0;
SELECT k, count(c), sum(s) FROM states GROUP BY k ORDER BY k SETTINGS implicit_merge_of_aggregate_function_states = 1;
SELECT k, count(c), sumMerge(s) FROM states GROUP BY k ORDER BY k SETTINGS implicit_merge_of_aggregate_function_states = 0;

-- The states are not merged implicitly in the query of a projection.
ALTER TABLE states ADD PROJECTION by_key_implicit (SELECT k, sum(s) GROUP BY k); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

DROP TABLE states;
