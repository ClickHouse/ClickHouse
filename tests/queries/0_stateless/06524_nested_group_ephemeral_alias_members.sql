-- In a query, the name `n` of a flattened Nested means the `Array` columns `n.*` that the query can read:
-- the `ALIAS` members are in it, the `EPHEMERAL` ones are not.

DROP TABLE IF EXISTS t_nested_group;
DROP TABLE IF EXISTS t_nested_ephemeral;

CREATE TABLE t_nested_group
(
    k UInt8,
    `n.e` Array(UInt8) EPHEMERAL,
    `n.a` Array(UInt8),
    `n.al` Array(UInt8) ALIAS arrayMap(x -> x + 10, `n.a`)
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_nested_group (k, n.e, n.a) VALUES (1, [7, 8], [1, 2]);

SELECT toJSONString(n) FROM t_nested_group;
SELECT toJSONString(n) FROM merge(currentDatabase(), '^t_nested_group$');
SELECT k FROM t_nested_group WHERE length(n) = 2;
SELECT n.a, n.al FROM t_nested_group ARRAY JOIN n ORDER BY n.a;
SELECT x.a, x.al FROM t_nested_group ARRAY JOIN n AS x ORDER BY x.a;
SELECT n.e FROM t_nested_group ARRAY JOIN n; -- { serverError UNKNOWN_IDENTIFIER }
SELECT x.e FROM t_nested_group ARRAY JOIN n AS x; -- { serverError UNKNOWN_IDENTIFIER }

-- A `DEFAULT` expression reads the given `EPHEMERAL` columns on `INSERT`, also through the name of the Nested.
CREATE TABLE t_nested_ephemeral
(
    k UInt8,
    n Nested(key String, value String) EPHEMERAL,
    m Map(String, String) DEFAULT CAST(n, 'Map(String, String)')
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_nested_ephemeral (k, n.key, n.value) VALUES (1, ['a', 'b'], ['x', 'y']);
SELECT k, m FROM t_nested_ephemeral;
SELECT n FROM t_nested_ephemeral; -- { serverError UNKNOWN_IDENTIFIER }

DROP TABLE t_nested_group;
DROP TABLE t_nested_ephemeral;
