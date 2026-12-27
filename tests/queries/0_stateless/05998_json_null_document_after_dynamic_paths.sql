-- A JSON null read as the default object must keep the rows of the dynamic paths created by earlier values aligned.
SET input_format_null_as_default = 1;

SELECT id, j, j.a FROM (SELECT id, CAST(s, 'JSON') AS j FROM values('id UInt8, s String', (1, '{"a":1}'), (2, 'null'), (3, '{"a":2}'))) ORDER BY id;
SELECT j, j.t.a FROM (SELECT '{"t":[{"a":1}, null, {"a":2}]}'::JSON(t Array(JSON)) AS j);
