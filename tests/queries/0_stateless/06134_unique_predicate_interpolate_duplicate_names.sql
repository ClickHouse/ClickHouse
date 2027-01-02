-- Several projection columns with the same name are interpolated by one `INTERPOLATE` item.
-- When the columns get distinct names from outside, the query sent to a shard must interpolate all of them.

SET prefer_localhost_replica = 0;

SELECT UNIQUE(
    SELECT number + 10 AS x, number + 10 AS x
    FROM numbers(2)
    ORDER BY number WITH FILL TO 3 INTERPOLATE (x AS x)
);

SELECT UNIQUE(
    SELECT number + 10 AS x, number + 10 AS x
    FROM remote('127.0.0.2', numbers(2))
    ORDER BY number WITH FILL TO 3 INTERPOLATE (x AS x)
);

SELECT a, b FROM
(
    SELECT number + 10 AS x, number + 10 AS x
    FROM remote('127.0.0.2', numbers(2))
    ORDER BY number WITH FILL TO 4 INTERPOLATE (x AS x + 1)
) AS t(a, b);
