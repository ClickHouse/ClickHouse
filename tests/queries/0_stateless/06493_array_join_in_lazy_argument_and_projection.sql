-- arrayJoin in a lazy argument of a short-circuit function and in the SELECT list is one expansion

SELECT arrayJoin(range(number + 1)) AS x FROM numbers(2) WHERE number = 0 OR x > 0 ORDER BY x;
SELECT arrayJoin(range(number + 1)) AS x FROM numbers(3) WHERE if(number = 0, 1, x > 1) ORDER BY x;
