-- `INTERSECT DISTINCT` executed as a join returns the types of the first arm, also when the join builds the first arm and
-- outputs the columns of the second one. `IDataType::equals` ignores the time zone of `DateTime` and custom names such as
-- `Bool`, so the columns of the second arm used to keep their own type.

SET rewrite_intersect_except_distinct_to_join = 1, query_plan_optimize_join_order_limit = 10;

SELECT d, toHour(d), toTypeName(d) FROM (SELECT toDateTime('2020-01-01 22:00:00', 'UTC') AS d INTERSECT DISTINCT SELECT toDateTime('2020-01-02 07:00:00', 'Asia/Tokyo'))
SETTINGS query_plan_join_swap_table = 'false';
SELECT d, toHour(d), toTypeName(d) FROM (SELECT toDateTime('2020-01-01 22:00:00', 'UTC') AS d INTERSECT DISTINCT SELECT toDateTime('2020-01-02 07:00:00', 'Asia/Tokyo'))
SETTINGS query_plan_join_swap_table = 'true';
SELECT d, toTypeName(d) FROM (SELECT toDateTime64('2020-01-01 22:00:00.123', 3, 'UTC') AS d INTERSECT DISTINCT SELECT toDateTime64('2020-01-02 07:00:00.123', 3, 'Asia/Tokyo'))
SETTINGS query_plan_join_swap_table = 'true';
SELECT b, toTypeName(b) FROM (SELECT true AS b INTERSECT DISTINCT SELECT 1::UInt8)
SETTINGS query_plan_join_swap_table = 'true';
SELECT a, n, t FROM
(
    SELECT [toDateTime('2020-01-01 22:00:00', 'UTC')] AS a, toNullable(toDateTime('2020-01-01 22:00:00', 'UTC')) AS n, tuple(toDateTime('2020-01-01 22:00:00', 'UTC'), true) AS t
    INTERSECT DISTINCT
    SELECT [toDateTime('2020-01-02 07:00:00', 'Asia/Tokyo')], toNullable(toDateTime('2020-01-02 07:00:00', 'Asia/Tokyo')), tuple(toDateTime('2020-01-02 07:00:00', 'Asia/Tokyo'), 1::UInt8)
)
SETTINGS query_plan_join_swap_table = 'true';
