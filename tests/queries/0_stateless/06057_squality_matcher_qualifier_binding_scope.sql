SET table_alias_hides_original_name = 1;
SET analyzer_compatibility_prefer_alias_over_subcolumn = 1;

CREATE TABLE squality_matcher_binding (x UInt64, v Tuple(z UInt64)) ENGINE = Memory;
INSERT INTO squality_matcher_binding VALUES (1, (100)), (2, (200));

-- The lambda argument binds the matcher qualifier in the inner scope.
SELECT o.x, (
    WITH (o -> tuple(o.*)) AS f
    SELECT f(o.v) FROM numbers(1)
) FROM squality_matcher_binding AS o ORDER BY o.x;

-- An inner expression alias binds the qualifier even when its value comes from the outer table.
SELECT o.x, (
    WITH o.v AS o
    SELECT tuple(o.*) FROM numbers(1)
) FROM squality_matcher_binding AS o ORDER BY o.x;

SELECT o.x, (
    WITH o.v AS o
    SELECT tuple(o.COLUMNS('z')) FROM numbers(1)
) FROM squality_matcher_binding AS o ORDER BY o.x;

DROP TABLE squality_matcher_binding;
