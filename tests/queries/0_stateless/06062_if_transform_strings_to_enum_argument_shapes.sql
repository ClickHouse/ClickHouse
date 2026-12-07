-- The analyzer pass IfTransformStringsToEnumPass implements the setting
-- optimize_if_transform_strings_to_enum, documented in src/Core/Settings.cpp:
-- "Replaces string-type arguments in If and Transform to enum."
-- The rewrite is wrapped into toString, so the visible result stays the same value with the same
-- type -- String or Nullable(String), never LowCardinality(String). That is stated in the
-- documentation of optimize_if_transform_const_strings_to_lowcardinality in the same file:
-- "This setting has no effect while optimize_if_transform_strings_to_enum is enabled: the Enum
-- rewrite takes precedence, and the result stays String (or Nullable(String))".
-- Only `if` and `transform` calls with the required literal argument shapes are rewritten. This
-- test checks the user-visible result of each argument shape that the pass has to leave alone: the
-- value and the result type must be the ones the plain function returns.
-- Both settings are pinned because the test randomizer sets them (tests/clickhouse-test).

SET optimize_if_transform_strings_to_enum = 1;
SET optimize_if_transform_const_strings_to_lowcardinality = 1;

-- The two shapes that are rewritten, as a control: the result is unchanged.
SELECT 'if, both branches are String literals' AS shape, if(materialize(1), 'a', 'b') AS v, toTypeName(v);
SELECT 'transform, 4 arguments, literal array and default' AS shape, transform(materialize('x'), ['x'], ['a'], 'd') AS v, toTypeName(v);

-- `if`: the then-branch is not a literal.
SELECT 'if, then-branch is not a literal' AS shape, if(materialize(1), materialize('a'), 'b') AS v, toTypeName(v);

-- `if`: the else-branch is not a literal.
SELECT 'if, else-branch is not a literal' AS shape, if(materialize(1), 'a', materialize('b')) AS v, toTypeName(v);

-- `if`: both branches are literals, but of type FixedString, not String.
SELECT 'if, branch literals are not String' AS shape, if(materialize(1), toFixedString('a', 1), toFixedString('b', 1)) AS v, toTypeName(v);

-- `if`: the else-branch literal is NULL, of type Nullable(Nothing), not String.
SELECT 'if, else-branch literal is NULL' AS shape, if(materialize(1), 'a', NULL) AS v, toTypeName(v);

-- `transform` without a default has 3 arguments; unmatched values keep the source value.
SELECT 'transform, 3 arguments, no default' AS shape, transform(materialize('x'), ['x', 'y'], ['a', 'b']) AS v, toTypeName(v);

-- `transform`: the array of destination values is constant, but not a literal.
SELECT 'transform, array of destinations is not a literal' AS shape, transform(materialize('x'), ['x'], identity(['a']), 'd') AS v, toTypeName(v);

-- `transform`: the default is not a literal.
SELECT 'transform, default is not a literal' AS shape, transform(materialize('x'), ['x'], ['a'], materialize('d')) AS v, toTypeName(v);

-- `transform`: the default literal is NULL, of type Nullable(Nothing), not String.
SELECT 'transform, default literal is NULL' AS shape, transform(materialize('x'), ['x'], ['a'], NULL) AS v, toTypeName(v);

-- `transform`: the array of destination values is empty, so every value gets the default.
SELECT 'transform, array of destinations is empty' AS shape, transform(materialize('x'), CAST([], 'Array(String)'), CAST([], 'Array(String)'), 'd') AS v, toTypeName(v);
