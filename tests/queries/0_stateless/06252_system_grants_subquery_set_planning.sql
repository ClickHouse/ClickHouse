SET enable_analyzer = 1;
SET rewrite_in_to_join = 0;
SET transform_null_in = 0;
SET use_query_condition_cache = 0;
SET use_index_for_in_with_subqueries = 1;
SET max_threads = 1;

DROP TABLE IF EXISTS grants_set_pk;
CREATE TABLE grants_set_pk (name String) ENGINE = MergeTree ORDER BY name
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760;
INSERT INTO grants_set_pk SELECT concat('grants_set_pk_', toString(number)) FROM numbers(30000);

-- Both orders share an `IN` set. The read budget allows one of four granules.
SELECT count()
FROM
(
    SELECT user_name AS name FROM system.grants
    UNION ALL
    SELECT name FROM grants_set_pk
)
WHERE name IN (SELECT 'grants_set_pk_42')
SETTINGS force_primary_key = 1, max_rows_to_read = 10000;

SELECT count()
FROM
(
    SELECT name FROM grants_set_pk
    UNION ALL
    SELECT user_name AS name FROM system.grants
)
WHERE name IN (SELECT 'grants_set_pk_42')
SETTINGS force_primary_key = 1, max_rows_to_read = 10000;

DROP TABLE grants_set_pk;

-- Building the set would exceed `max_rows_in_set`. A sort, aggregation or outer query
-- can prevent `LIMIT 0` from reaching the source as a limit hint.
SET max_rows_in_set = 2, set_overflow_mode = 'throw', exact_rows_before_limit = 0;

SELECT * FROM system.grants
WHERE user_name IN (SELECT toString(number) FROM numbers(100))
LIMIT 0;

SELECT * FROM system.grants
WHERE user_name IN (SELECT toString(number) FROM numbers(100))
ORDER BY user_name LIMIT 0;

SELECT count() FROM system.grants
WHERE user_name IN (SELECT toString(number) FROM numbers(100))
LIMIT 0;

SELECT user_name, count() FROM system.grants
WHERE user_name IN (SELECT toString(number) FROM numbers(100))
GROUP BY user_name LIMIT 0;

SELECT DISTINCT user_name FROM system.grants
WHERE user_name IN (SELECT toString(number) FROM numbers(100))
LIMIT 0;

SELECT * FROM
(
    SELECT * FROM system.grants
    WHERE user_name IN (SELECT toString(number) FROM numbers(100))
)
LIMIT 0;

SET max_rows_in_set = DEFAULT;

-- With index analysis disabled, even a supported `IN` must leave its subquery unevaluated during planning.
SET use_index_for_in_with_subqueries = 0;
SET ignore_format_null_for_explain = 0;

EXPLAIN PLAN SELECT * FROM system.grants
WHERE user_name IN (SELECT toString(throwIf(number = 0)) FROM numbers(1))
FORMAT Null;

-- Unsupported predicates must also leave their subqueries unevaluated.
EXPLAIN PLAN SELECT * FROM system.grants
WHERE user_name NOT IN (SELECT toString(throwIf(number = 0)) FROM numbers(1))
FORMAT Null;

EXPLAIN PLAN SELECT * FROM system.grants
WHERE lower(user_name) IN (SELECT toString(throwIf(number = 0)) FROM numbers(1))
FORMAT Null;

-- Only the equality can be pushed down. The entire `OR` stays in the final filter.
EXPLAIN PLAN SELECT * FROM system.grants
WHERE user_name = '42'
  AND (role_name IN (SELECT toString(throwIf(number = 0)) FROM numbers(1)) OR role_name IS NULL)
FORMAT Null;
