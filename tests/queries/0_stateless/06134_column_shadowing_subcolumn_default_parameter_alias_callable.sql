-- The default of `d` reads the sizes of the calculated column `abs`. In the second lambda, `f AS abs` is the parameter
-- `f` as a value, but as a function it is the callable alias `f` of the first lambda, because a function call is not
-- resolved to a parameter. The rewrite renames the alias `abs` together with its calls, so `abs(-2)` still calls `f`
-- and not the built-in `abs`, whether the insert supplies `abs` or not.

DROP TABLE IF EXISTS t_shadow_parameter_alias_callable;

CREATE TABLE t_shadow_parameter_alias_callable
(
    id UInt8,
    abs Array(UInt64) DEFAULT [7],
    d Int64 DEFAULT arraySum(arrayMap((y -> y + 1) AS f, [0]))
        + arraySum(arrayMap(f -> (f AS abs) + abs(-2) + `abs.size0`, [0]))
) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_parameter_alias_callable (id, abs) VALUES (1, [7]);
INSERT INTO t_shadow_parameter_alias_callable (id) VALUES (2);
SELECT id, abs, d FROM t_shadow_parameter_alias_callable ORDER BY id;

DROP TABLE t_shadow_parameter_alias_callable;
