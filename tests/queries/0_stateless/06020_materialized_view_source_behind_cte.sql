-- A materialized view finds its source table behind a CTE reference, which is kept in the stored definition:
-- an insert into the source fires the view, and the view reads only the inserted block.

SET enable_materialized_cte = 1;

CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst (kind String, x UInt64) ENGINE = MergeTree ORDER BY (kind, x);

-- This row is in the source before the views exist, so it must never reach `dst`.
INSERT INTO src VALUES (1);

CREATE MATERIALIZED VIEW mv_plain TO dst AS
WITH c AS (SELECT x FROM src) SELECT 'plain' AS kind, x FROM c;

CREATE MATERIALIZED VIEW mv_materialized TO dst AS
WITH c AS MATERIALIZED (SELECT x FROM src) SELECT 'materialized' AS kind, x FROM c;

-- A chain with a forward reference.
CREATE MATERIALIZED VIEW mv_chain TO dst AS
WITH c2 AS (SELECT x FROM c1), c1 AS (SELECT x FROM src) SELECT 'chain' AS kind, x FROM c2;

-- The CTE has the name of an existing table: the source is `src`, not `other`.
CREATE MATERIALIZED VIEW mv_shadow TO dst AS
WITH other AS (SELECT x FROM src) SELECT 'shadow' AS kind, x FROM other;

SELECT name, replaceAll(as_select, currentDatabase(), 'default')
FROM system.tables WHERE database = currentDatabase() AND name LIKE 'mv\\_%' ORDER BY name;

INSERT INTO src VALUES (2);
INSERT INTO other VALUES (50);

SELECT 'after insert';
SELECT * FROM dst ORDER BY kind, x;

DETACH TABLE mv_plain;
DETACH TABLE mv_materialized;
DETACH TABLE mv_chain;
DETACH TABLE mv_shadow;
ATTACH TABLE mv_plain;
ATTACH TABLE mv_materialized;
ATTACH TABLE mv_chain;
ATTACH TABLE mv_shadow;

INSERT INTO src VALUES (3);
INSERT INTO other VALUES (51);

SELECT 'after attach';
SELECT * FROM dst ORDER BY kind, x;
