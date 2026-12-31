-- https://github.com/ClickHouse/ClickHouse/issues/147541
-- A `PREWHERE` condition or a row policy of type `Nullable(Nothing)` is NULL for every row, so it matches no rows.

DROP TABLE IF EXISTS t;
CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 'a'), (2, 'b');

-- Read the data instead of skipping it by the index or by a cached condition.
SET use_primary_key = 0, use_query_condition_cache = 0;

SELECT count() FROM t PREWHERE s < materialize(NULL);
SELECT sum(id) FROM t WHERE s < materialize(NULL) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT count() FROM t PREWHERE if(s = 'a', NULL, NULL);
SELECT count() FROM t PREWHERE s < materialize(NULL) WHERE id > 0;

SELECT 'row policy';
CREATE ROW POLICY p ON t USING s < materialize(NULL) TO ALL;
SELECT count() FROM t;
DROP ROW POLICY p ON t;

SELECT 'rows that must stay';
SELECT count() FROM t PREWHERE isNull(s < materialize(NULL));
SELECT id FROM t PREWHERE s < materialize(NULL) OR id = 1;

SELECT 'lightweight delete';
DELETE FROM t WHERE id = 2;
SELECT count() FROM t PREWHERE s < materialize(NULL);

DROP TABLE t;
