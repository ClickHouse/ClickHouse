-- Unknown escape sequences keep their backslash with input_format_json_throw_on_bad_escape_sequence = 0
SET input_format_json_throw_on_bad_escape_sequence = 0;

SELECT hex(a) FROM format(JSONEachRow, 'a String', $$
{"a" : "\q"}
{"a" : "x\qy"}
{"a" : "\x41"}
{"a" : "\'"}
{"a" : "\q\n"}
{"a" : "\\q"}
$$);
