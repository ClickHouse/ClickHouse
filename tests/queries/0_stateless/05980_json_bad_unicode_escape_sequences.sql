-- A `\u` escape in a JSON string needs four hexadecimal digits and must not be a lone low surrogate.

SELECT isValidUTF8(body), hex(body) FROM format(JSONEachRow, 'body String', ' {"body":"\\udc00"} '); -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT body, hex(body) FROM format(JSONEachRow, 'body String', ' {"body":"\\u12 and more"} '); -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT hex(body) FROM format(JSONEachRow, 'body String', '{"body":"\\udfff"}'); -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT hex(body) FROM format(JSONEachRow, 'body String', '{"body":"\\u123"}'); -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT hex(body) FROM format(JSONEachRow, 'body String', '{"body":"\\ud800\\udc0 "}'); -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }
SELECT x FROM format(JSONEachRow, 'x UInt8', '{"x":1,"unknown":"\\udc00"}'); -- { serverError CANNOT_PARSE_ESCAPE_SEQUENCE }

SELECT hex(body) FROM format(JSONEachRow, 'body String', '{"body":"\\u07FF\\u0800\\uD7FF\\uE000\\uFFFF\\ud83d\\ude00\\uDBFF\\uDFFF"}');

SET input_format_json_throw_on_bad_escape_sequence = 0;
SELECT body FROM format(JSONEachRow, 'body String', '{"body":"\\udc00"}');
SELECT body FROM format(JSONEachRow, 'body String', '{"body":"\\u12 and more"}');
SELECT body FROM format(JSONEachRow, 'body String', '{"body":"\\ud800\\udc0 x"}');
