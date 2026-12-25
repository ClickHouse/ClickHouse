DROP TABLE IF EXISTS t_alias_expression_name;
CREATE TABLE t_alias_expression_name
(
    c UInt64,
    `toString(c)` String,
    s String ALIAS toString(c),
    from_column String ALIAS lower(`toString(c)`),
    from_expression String ALIAS lower(toString(c)),
    from_alias String ALIAS concat(s, '!')
)
ENGINE = MergeTree ORDER BY c;

INSERT INTO t_alias_expression_name (c, `toString(c)`) VALUES (1, 'X'), (2, 'Y'), (3, 'Z');
SELECT c, s, `toString(c)` FROM t_alias_expression_name ORDER BY c;
SELECT c, `toString(c)` FROM t_alias_expression_name WHERE s = '2' ORDER BY c;

-- Both lower calls have the same generated name, but their inputs differ.
SELECT from_column, from_expression, from_alias FROM t_alias_expression_name ORDER BY c;
SELECT from_expression, from_column FROM t_alias_expression_name ORDER BY c;

DROP TABLE t_alias_expression_name;
