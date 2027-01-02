-- https://github.com/ClickHouse/ClickHouse/issues/148042
-- An outer column that the subquery already has in `GROUP BY` must not become a second aggregation key.

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS u;

CREATE TABLE t (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE u (id UInt64, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 10), (2, 3), (2, 20), (3, 30);
INSERT INTO u VALUES (1, 1), (2, 2), (2, 3), (3, 3);

SET enable_join_runtime_filters = 1;

SELECT DISTINCT trim(explain) FROM
(
    EXPLAIN actions = 1, pretty = 0, compact = 0
    SELECT id FROM t WHERE '1' < (SELECT toString(t.id) FROM u WHERE u.id = t.id GROUP BY t.id)
)
WHERE explain LIKE '%Keys:%';

SET query_plan_filter_push_down = 0;

SELECT id FROM t WHERE '1' < (SELECT toString(t.id) FROM u WHERE u.id = t.id GROUP BY t.id) ORDER BY id;
SELECT id, k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id GROUP BY t.k, t.id HAVING t.id > 1) ORDER BY id, k;
-- `t.k` is not in `GROUP BY`, so it is still added to the keys.
SELECT id, k, (SELECT count() FROM u WHERE u.id = t.id AND u.v < t.k GROUP BY t.id HAVING t.id > 1) FROM t ORDER BY id, k;

DROP TABLE t;
DROP TABLE u;
