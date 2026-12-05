-- A `UInt8` member converted to a nested `Bool` is normalized to `true` (stored byte 1) also when the
-- destination has a `Dynamic` member and a sibling member is replaced with its default.

SET input_format_values_deduce_templates_of_expressions = 0;
SET input_format_null_as_default = 1;

DROP TABLE IF EXISTS t_values_nested_bool_dynamic;
CREATE TABLE t_values_nested_bool_dynamic (v Tuple(Tuple(Bool, Dynamic), UInt8)) ENGINE = Memory;
INSERT INTO t_values_nested_bool_dynamic VALUES (((toUInt8(2), CAST(1, 'Dynamic')), NULL));
SELECT toUInt8(v.1.1), v.1.1 = true, v.1.2, dynamicType(v.1.2), v.2 FROM t_values_nested_bool_dynamic;
DROP TABLE t_values_nested_bool_dynamic;

WITH CAST(((toUInt8(2), CAST(1, 'Dynamic')), toUInt8(0)), 'Tuple(Tuple(Bool, Dynamic), UInt8)') AS v
SELECT toUInt8(v.1.1), v.1.1 = true;
