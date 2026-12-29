-- Random settings limits: execute_exists_as_scalar_subquery=(1, 1)
-- A nonzero `max_rows_to_group_by` must not make `EXISTS` ignore an `arrayJoin` above an aggregate without correlated input.

SELECT count() FROM numbers(3) AS l WHERE EXISTS (SELECT l.number, arrayJoin(CAST([], 'Array(UInt8)')) FROM (SELECT number FROM numbers(1) GROUP BY number)) SETTINGS max_rows_to_group_by = 0;
SELECT count() FROM numbers(3) AS l WHERE EXISTS (SELECT l.number, arrayJoin(CAST([], 'Array(UInt8)')) FROM (SELECT number FROM numbers(1) GROUP BY number)) SETTINGS max_rows_to_group_by = 10;
SELECT count() FROM numbers(3) AS l WHERE NOT EXISTS (SELECT l.number, arrayJoin(CAST([], 'Array(UInt8)')) FROM (SELECT number FROM numbers(1) GROUP BY number)) SETTINGS max_rows_to_group_by = 10;
SELECT count() FROM numbers(3) AS l WHERE EXISTS (SELECT arrayJoin(if(l.number = 1, CAST([], 'Array(UInt8)'), [1])) FROM (SELECT number FROM numbers(1) GROUP BY number)) SETTINGS max_rows_to_group_by = 10;
SELECT count() FROM numbers(3) AS l WHERE EXISTS (SELECT l.number, arrayJoin([1, 2]) FROM (SELECT number FROM numbers(1) GROUP BY number)) SETTINGS max_rows_to_group_by = 10;
