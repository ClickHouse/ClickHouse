-- The scalar subqueries have the same alias but different states: no rows vs. one empty string.
SELECT
    hex((SELECT unhex('00')::AggregateFunction(1, groupConcat(','), String) AS s)),
    hex((SELECT unhex('8000')::AggregateFunction(1, groupConcat(','), String) AS s));

SELECT
    hex((SELECT unhex('8000')::AggregateFunction(1, groupConcat(','), String) AS s)),
    hex((SELECT unhex('00')::AggregateFunction(1, groupConcat(','), String) AS s));
