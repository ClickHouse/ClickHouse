-- An expression in `VALUES` that evaluates to NULL is parsed with an expression template.
-- A column whose type can contain NULL keeps it, like a NULL literal and `INSERT SELECT` do.

SET input_format_null_as_default = 1;
SET input_format_values_deduce_templates_of_expressions = 1;

DROP TABLE IF EXISTS t_lc;
CREATE TABLE t_lc
(
    id UInt32,
    lc LowCardinality(Nullable(String)) DEFAULT 'def',
    n Nullable(String) DEFAULT 'def',
    s LowCardinality(String) DEFAULT 'def'
) ENGINE = Memory;

INSERT INTO t_lc VALUES (1, NULL, NULL, NULL), (2, nullIf('a', 'a'), nullIf('a', 'a'), nullIf('a', 'a')), (3, nullIf('b', 'c'), nullIf('b', 'c'), nullIf('b', 'c')), (4, nullIf('d', 'd'), nullIf('d', 'd'), nullIf('d', 'd'));
INSERT INTO t_lc VALUES (5, concat('e', 'f'), concat('e', 'f'), concat('e', 'f')), (6, concat(NULL, 'f'), concat(NULL, 'f'), concat(NULL, 'f')), (7, concat('g', 'h'), concat('g', 'h'), concat('g', 'h'));
SELECT * FROM t_lc ORDER BY id;

DROP TABLE IF EXISTS t_dyn;
CREATE TABLE t_dyn
(
    id UInt32,
    d Dynamic DEFAULT 42,
    v Variant(String, UInt64) DEFAULT 'def'
) ENGINE = Memory;

INSERT INTO t_dyn VALUES (1, nullIf(1, 1), nullIf('a', 'a')), (2, nullIf(2, 3), nullIf('b', 'c')), (3, nullIf(4, 4), nullIf('d', 'd'));
SELECT id, d, isNull(d), v, isNull(v) FROM t_dyn ORDER BY id;

DROP TABLE t_lc;
DROP TABLE t_dyn;
