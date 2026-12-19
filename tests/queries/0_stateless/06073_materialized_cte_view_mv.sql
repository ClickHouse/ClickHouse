SET async_insert = 0;
SET describe_compact_output = 1;

CREATE TABLE src (x UInt64) ENGINE = Memory;
INSERT INTO src VALUES (99);

-- Only the inserted block should reach either view. The unaliased `IN` must keep
-- its generated name, otherwise the inner table silently receives a default zero.
SET enable_materialized_cte = 0;
CREATE MATERIALIZED VIEW mv_off ENGINE = MergeTree ORDER BY k AS
WITH m AS MATERIALIZED (SELECT x, generateUUIDv4() AS u FROM src)
SELECT a.x AS k, a.u = b.u AS same, (a.x, b.x) IN (SELECT number, number FROM numbers(1, 4))
FROM m AS a CROSS JOIN m AS b;

SET enable_materialized_cte = 1;
CREATE MATERIALIZED VIEW mv_on ENGINE = MergeTree ORDER BY k AS
WITH m AS MATERIALIZED (SELECT x, generateUUIDv4() AS u FROM src)
SELECT a.x AS k, a.u = b.u AS same, (a.x, b.x) IN (SELECT number, number FROM numbers(1, 4))
FROM m AS a CROSS JOIN m AS b;

DESCRIBE TABLE mv_off;
DESCRIBE TABLE mv_on;

SET enable_materialized_cte = 0;
INSERT INTO src VALUES (1);
SET enable_materialized_cte = 1;
INSERT INTO src VALUES (2);

DETACH TABLE mv_off SYNC;
ATTACH TABLE mv_off;
DETACH TABLE mv_on SYNC;
ATTACH TABLE mv_on;
DESCRIBE TABLE mv_off;
DESCRIBE TABLE mv_on;

SET enable_materialized_cte = 0;
INSERT INTO src VALUES (3);
SET enable_materialized_cte = 1;
INSERT INTO src VALUES (4);

SELECT * FROM mv_off ORDER BY k;
SELECT * FROM mv_on ORDER BY k;

DROP TABLE mv_off;
DROP TABLE mv_on;
DROP TABLE src;
