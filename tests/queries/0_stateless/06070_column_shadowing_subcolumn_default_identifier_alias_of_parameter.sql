-- The default of `d` reads the sizes of the column `abs`, supplied or calculated. The outer lambda has the callable
-- alias `abs`, and the inner lambda has the parameter `abs` with the alias `negate`: as a value, `negate` is the
-- parameter, but as a function it is the callable alias `abs` of the outer lambda. The rewrite cannot keep both, so it
-- refuses instead of calling the built-in `negate`.

DROP TABLE IF EXISTS t_shadow_identifier_alias_of_parameter;

CREATE TABLE t_shadow_identifier_alias_of_parameter
(
    id UInt64,
    abs Array(UInt64) DEFAULT [7],
    d Int64 DEFAULT arraySum(arrayMap(x ->
        arraySum(arrayMap((y -> y + 1) AS abs, [0]))
        + arraySum(arrayMap(abs -> (abs AS negate) + negate(-2), [0]))
        + `abs.size0`, [99]))
) ENGINE = MergeTree ORDER BY id;

INSERT INTO t_shadow_identifier_alias_of_parameter (id, abs) VALUES (1, [7]); -- { serverError NOT_IMPLEMENTED }
INSERT INTO t_shadow_identifier_alias_of_parameter (id) VALUES (2); -- { serverError NOT_IMPLEMENTED }

SELECT id, d FROM t_shadow_identifier_alias_of_parameter ORDER BY id;

DROP TABLE t_shadow_identifier_alias_of_parameter;
