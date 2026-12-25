-- JSON objects inferred as String must not break header detection with the JSON escaping rule.

SET format_custom_escaping_rule = 'JSON', input_format_json_try_infer_named_tuples_from_objects = 0;

SELECT c1, toTypeName(c1) FROM format(CustomSeparated, '{"k":1}\n{"j":"a"}\n');
SELECT c1, toTypeName(c1) FROM format(CustomSeparatedIgnoreSpaces, '{"k":1}\n{"j":"a"}\n');

-- Unquoted values in the first row (big integers, objects) cannot be column names, so the first row is data.
SELECT * FROM format(CustomSeparated, '123456789012345678901234567890\t"a"\n123456789012345678901234567890\t5\n');
SELECT * FROM format(CustomSeparated, '{"k":1}\t"a"\n{"k":2}\t5\n');
SELECT * FROM format(CustomSeparated, '123456789012345678901234567890\n123456789012345678901234567891\n');
