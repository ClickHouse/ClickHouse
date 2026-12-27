-- The analyzer builds the node of a table column on its first request.
-- Queries that request a few columns and then need all of them: a matcher, a Nested prefix and a typo hint after a column.

DROP TABLE IF EXISTS t_lazy_column_nodes;

CREATE TABLE t_lazy_column_nodes
(
    id UInt64,
    m Map(String, UInt64),
    tup Tuple(a UInt64, b String),
    n Nested(x UInt64, y String),
    a1 UInt64 ALIAS a2 + 1,
    a2 UInt64 ALIAS id * 10,
    a3 String ALIAS toString(a1) || '-' || tup.b,
    a4 Int32 ALIAS m['k'],
    a5 UInt64 ALIAS tup.a + a4,
    metric_x UInt64 ALIAS m['x'],
    metric_y UInt64 ALIAS m['y'],
    other_z UInt64 ALIAS m['z']
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_lazy_column_nodes (id, m, tup, n.x, n.y) VALUES (1, {'k': 5, 'x': 7}, (100, 'b1'), [1, 2], ['p', 'q']), (2, {'y': 3}, (200, 'b2'), [3], ['r']);

SELECT id, a1, * FROM t_lazy_column_nodes ORDER BY id FORMAT Vertical SETTINGS asterisk_include_alias_columns = 1;
SELECT id, n FROM t_lazy_column_nodes ORDER BY id;
SELECT tup.a, m.keys, a4 FROM t_lazy_column_nodes ORDER BY id;
SELECT id, a6 FROM t_lazy_column_nodes; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_lazy_column_nodes;

-- A materialized CTE is a table. Its second column `q` has the generated name `q_1`, which a query cannot use,
-- so the name of the column `q_1` of another table is not ambiguous.
WITH t AS MATERIALIZED (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q))
SELECT * FROM t AS a CROSS JOIN t AS b CROSS JOIN (SELECT materialize(5) AS q_1) AS c FORMAT TSVWithNames SETTINGS enable_materialized_cte = 1;
WITH t AS MATERIALIZED (SELECT materialize(1) AS q, * FROM (SELECT materialize(2) AS q))
SELECT q_1 FROM t AS a CROSS JOIN t AS b SETTINGS enable_materialized_cte = 1; -- { serverError UNKNOWN_IDENTIFIER }
