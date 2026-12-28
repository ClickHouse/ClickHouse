SET transform_null_in = 0;
WITH (SELECT groupArray(toFixedString('ab', 3)::Dynamic) FROM numbers(1)) AS rhs
SELECT materialize('ab') IN rhs, materialize('ab') NOT IN rhs;
WITH toFixedString('ab', 3)::Dynamic AS x
SELECT 'ab' IN materialize([x]), 'ab' IN materialize(tuple(x)),
       ('ab', 1) IN materialize([(x, 1)]), 'ab' IN materialize(['ab\0'::Dynamic]);
SET transform_null_in = 1;
WITH (SELECT groupArray(toFixedString('ab', 3)::Dynamic) FROM numbers(1)) AS rhs
SELECT materialize('ab') IN rhs, materialize('ab') NOT IN rhs;
WITH toFixedString('ab', 3)::Dynamic AS x
SELECT 'ab' IN materialize([x]), 'ab' IN materialize(tuple(x)),
       ('ab', 1) IN materialize([(x, 1)]), 'ab' IN materialize(['ab\0'::Dynamic]);

SELECT materialize('1') IN materialize([toUInt8(1)::Dynamic]),
       materialize('x') IN materialize([[1]::Dynamic]),
       materialize('ab') IN materialize(['ab'::Dynamic]),
       materialize(NULL::Nullable(String)) IN materialize([NULL::Dynamic]);
WITH toFixedString('ab', 3)::Dynamic AS x
SELECT ('ab', NULL::Nullable(UInt8)) IN materialize([(x, NULL::Nullable(UInt8))]),
       ('ab', 2) IN materialize([(x, 1)]);
