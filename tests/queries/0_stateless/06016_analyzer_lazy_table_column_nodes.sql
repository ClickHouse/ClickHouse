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

-- Ignoring case, `Ab` and `aB` are one ambiguous name, and a name that starts with it can still be another column.
CREATE TABLE t_lazy_column_nodes
(
    id UInt64,
    Ab JSON,
    aB JSON,
    `ab.a` JSON,
    foo UInt64,
    Foo UInt64 ALIAS foo + 1
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO t_lazy_column_nodes (id, Ab, aB, `ab.a`, foo) VALUES (1, '{"a":{"Path":10}}', '{"a":{"Path":20}}', '{"Path":30}', 5);

SELECT ID, ab.a.Path FROM t_lazy_column_nodes SETTINGS enable_case_insensitive_syntax = 1;
SELECT ID, Foo FROM t_lazy_column_nodes SETTINGS enable_case_insensitive_syntax = 1; -- { serverError AMBIGUOUS_IDENTIFIER }

DROP TABLE t_lazy_column_nodes;
