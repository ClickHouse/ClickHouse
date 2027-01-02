-- `JSONStringsEachRow` and `JSONCompactStringsEachRow` write NULL as 'ᴺᵁᴸᴸ', so the text 'null' is a value
-- in a column that can hold it. In other columns, such as numbers, it still means NULL.

SET input_format_null_as_default = 1;

SELECT 'round trip of the text';
SELECT number, s, isNull(s)
FROM format(JSONStringsEachRow, 'number UInt8, s Nullable(String)', (
    SELECT arrayStringConcat(groupArray(formatRow('JSONStringsEachRow', number, s)))
    FROM (SELECT number, [NULL, 'null', 'NULL', 'Null', 'x']::Array(Nullable(String))[number + 1] AS s FROM numbers(5))))
ORDER BY number;
SELECT c1, c2, isNull(c2)
FROM format(JSONCompactStringsEachRow, 'c1 UInt8, c2 Nullable(String)', (
    SELECT arrayStringConcat(groupArray(formatRow('JSONCompactStringsEachRow', number, s)))
    FROM (SELECT number, [NULL, 'null', 'NULL', 'Null', 'x']::Array(Nullable(String))[number + 1] AS s FROM numbers(5))))
ORDER BY c1;

SELECT 'types that can hold the text';
SELECT * FROM format(JSONStringsEachRow,
    'i UInt8, s String DEFAULT \'def\', ns Nullable(String), fs Nullable(FixedString(4)), ls LowCardinality(String), lns LowCardinality(Nullable(String)), e8 Nullable(Enum8(\'null\' = 1, \'b\' = 2)), e16 Enum16(\'a\' = 1, \'null\' = 1000), v Variant(String, UInt64), d Dynamic',
    '{"i":"0","s":"null","ns":"null","fs":"null","ls":"null","lns":"null","e8":"null","e16":"null","v":"null","d":"null"}
     {"i":"1","s":"ᴺᵁᴸᴸ","ns":"ᴺᵁᴸᴸ","fs":"ᴺᵁᴸᴸ","ls":"ᴺᵁᴸᴸ","lns":"ᴺᵁᴸᴸ","e8":"ᴺᵁᴸᴸ","e16":"ᴺᵁᴸᴸ","v":"ᴺᵁᴸᴸ","d":"ᴺᵁᴸᴸ"}')
ORDER BY i FORMAT JSONEachRow;

SELECT 'types that cannot';
SELECT * FROM format(JSONStringsEachRow,
    'n Nullable(UInt8), nd UInt8 DEFAULT 7, dt Nullable(Date), fs Nullable(FixedString(3)), e Nullable(Enum8(\'a\' = 1)), a Array(UInt8) DEFAULT [1], v Variant(UInt64, Date)',
    '{"n":"null","nd":"null","dt":"NULL","fs":"null","e":"null","a":"null","v":"null"}')
FORMAT JSONEachRow;

SELECT 'without null_as_default';
SELECT * FROM format(JSONStringsEachRow, 's String, ns Nullable(String), n Nullable(UInt8)', '{"s":"null","ns":"null","n":"null"}')
SETTINGS input_format_null_as_default = 0 FORMAT JSONEachRow;

SELECT 'the charset of Pretty formats does not change NULL';
SELECT formatRowNoNewline('JSONStringsEachRow', NULL::Nullable(String) AS s, 'NULL' AS t), formatRowNoNewline('JSONCompactStringsEachRow', NULL::Nullable(String), 'NULL')
SETTINGS output_format_pretty_grid_charset = 'ASCII' FORMAT TSVRaw;
SELECT NULL::Nullable(String) AS s FORMAT JSONCompactStringsEachRow SETTINGS output_format_pretty_grid_charset = 'ASCII';

SET input_format_null_as_default = 0;
SELECT isNull(s), dynamicType(s)
FROM format(JSONStringsEachRow, 's Dynamic', (
    SELECT formatRowNoNewline('JSONStringsEachRow', NULL::Dynamic AS s)));
SELECT isNull(s), dynamicType(s)
FROM format(JSONCompactStringsEachRow, 's Dynamic', (
    SELECT formatRowNoNewline('JSONCompactStringsEachRow', NULL::Dynamic)));
SELECT isNull(s), dynamicType(s), s FROM format(JSONStringsEachRow, 's Dynamic', '{"s":"null"}');
