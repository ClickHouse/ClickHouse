-- Resolving the scalar subquery separates the calls by a full second.
-- A different spelling must not cause a second capture of the current time.
SELECT a = b, a = c, a = d, pause
FROM
(
    SELECT now() AS a, (SELECT sleep(1)) AS pause, CURRENT_TIMESTAMP() AS b, NOW() AS c, localtimestamp() AS d
);

SELECT now64(9) = NOW64(9);

-- Arguments must still distinguish the return types.
SELECT timezoneOf(now('UTC')), timezoneOf(NOW('Asia/Tokyo'));
