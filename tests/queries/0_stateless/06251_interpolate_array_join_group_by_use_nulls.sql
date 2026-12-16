-- with group_by_use_nulls the projection is resolved last, INTERPOLATE must still see its arrayJoin
SET group_by_use_nulls = 1;

SELECT n, v, arrayJoin([7]) AS a FROM (SELECT number * 2 AS n, number * 100 AS v FROM numbers(3)) GROUP BY GROUPING SETS ((n, v)) ORDER BY n WITH FILL INTERPOLATE (v AS v + a);
SELECT k, arrayJoin([k + 1]) AS a, count() AS c FROM (SELECT number * 2 AS k FROM numbers(3)) GROUP BY ROLLUP(k) ORDER BY k WITH FILL INTERPOLATE (c AS c + a);

SELECT n, v FROM (SELECT number * 2 AS n, number * 100 AS v FROM numbers(3)) GROUP BY GROUPING SETS ((n, v)) ORDER BY n WITH FILL INTERPOLATE (v AS v + arrayJoin([7])); -- { serverError UNSUPPORTED_METHOD }
