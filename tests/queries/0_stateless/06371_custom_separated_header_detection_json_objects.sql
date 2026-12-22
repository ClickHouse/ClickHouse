-- JSON objects inferred as String must not break header detection with the JSON escaping rule.

SET format_custom_escaping_rule = 'JSON', input_format_json_try_infer_named_tuples_from_objects = 0;

SELECT c1, toTypeName(c1) FROM format(CustomSeparated, '{"k":1}\n{"j":"a"}\n');
SELECT c1, toTypeName(c1) FROM format(CustomSeparatedIgnoreSpaces, '{"k":1}\n{"j":"a"}\n');
