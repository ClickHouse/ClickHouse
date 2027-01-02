-- A filter that tells `-0.` from `0.` is not pushed below GROUP BY, DISTINCT and LIMIT BY, which treat them as one key.

SET query_plan_filter_push_down = 1;

SELECT 'GROUP BY';
SELECT groupArray((1 / x, c)) FROM (SELECT x, count() AS c FROM (SELECT arrayJoin([0., -0.]) AS x) GROUP BY x HAVING 1 / x < 0);
SELECT groupArray((k, 1 / x)) FROM (SELECT k, x FROM (SELECT number AS k, arrayJoin([0., -0.]) AS x FROM numbers(2)) GROUP BY k, x HAVING k = 1 AND 1 / x < 0);

SELECT 'DISTINCT';
SELECT groupArray(1 / x) FROM (SELECT DISTINCT x FROM (SELECT arrayJoin([0., -0.]) AS x)) WHERE 1 / x < 0;
SELECT groupArray(1 / x) FROM (SELECT DISTINCT x FROM (SELECT toFloat32(arrayJoin([0., -0.])) AS x)) WHERE 1 / x < 0;

SELECT 'LIMIT BY';
SELECT groupArray(1 / x) FROM (SELECT x FROM (SELECT arrayJoin([0., -0.]) AS x) LIMIT 1 BY x) WHERE 1 / x < 0;

SELECT 'EXCEPT DISTINCT';
SELECT groupArray(1 / x) FROM (SELECT arrayJoin([0., -0.]) AS x EXCEPT DISTINCT SELECT 1.) WHERE 1 / x < 0 SETTINGS rewrite_intersect_except_distinct_to_join = 0;

SELECT 'INTERSECT DISTINCT';
SELECT groupArray(1 / x) FROM (SELECT arrayJoin([0., -0.]) AS x INTERSECT DISTINCT SELECT 0.) WHERE 1 / x < 0 SETTINGS rewrite_intersect_except_distinct_to_join = 0;
