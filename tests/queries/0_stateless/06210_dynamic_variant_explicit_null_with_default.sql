-- An explicit NULL is stored as NULL in Dynamic and Variant columns with a DEFAULT,
-- an omitted value still gets the DEFAULT, and a NULL into a non-Nullable column still gets its DEFAULT.
SET input_format_null_as_default = 1;
SET input_format_defaults_for_omitted_fields = 1;

SELECT 'Values';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(Values, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '(1, NULL, NULL, NULL), (2, DEFAULT, DEFAULT, DEFAULT), (3, concat(\'a\', \'b\'), concat(\'a\', \'b\'), 3), (4, NULL, NULL, NULL)')
ORDER BY id;

SELECT 'JSONEachRow';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(JSONEachRow, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '{"id":1,"x":null,"v":null,"n":null}\n{"id":2}')
ORDER BY id;

SELECT 'JSONCompactEachRow';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(JSONCompactEachRow, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '[1, null, null, null]')
ORDER BY id;

SELECT 'CSV';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(CSV, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1,\\N,\\N,\\N')
ORDER BY id;

SELECT 'TSV';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(TSV, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1\t\\N\t\\N\t\\N')
ORDER BY id;

SELECT 'TSVRaw';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(TSVRaw, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1\t\\N\t\\N\t\\N')
ORDER BY id;

SELECT 'CustomSeparated';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(CustomSeparated, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1\t\\N\t\\N\t\\N\n')
ORDER BY id;

SELECT 'CustomSeparated Quoted';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(CustomSeparated, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1\tNULL\tNULL\tNULL\n')
ORDER BY id
SETTINGS format_custom_escaping_rule = 'Quoted';

SELECT 'CustomSeparated JSON';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(CustomSeparated, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1\tnull\tnull\tnull\n')
ORDER BY id
SETTINGS format_custom_escaping_rule = 'JSON';

SELECT 'CustomSeparated CSV';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(CustomSeparated, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1\t\\N\t\\N\t\\N\n')
ORDER BY id
SETTINGS format_custom_escaping_rule = 'CSV';

SELECT 'Regexp';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(Regexp, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '1 \\N \\N \\N')
ORDER BY id
SETTINGS format_regexp = '(\\d+) (\\S+) (\\S+) (\\S+)', format_regexp_escaping_rule = 'Raw';

SELECT 'TSKV';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(TSKV, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    'id=1\tx=\\N\tv=\\N\tn=\\N\nid=2\n')
ORDER BY id;

SELECT 'MySQLDump';
SELECT id, x, dynamicType(x), v, variantType(v), n
FROM format(MySQLDump, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    'INSERT INTO t VALUES (1,NULL,NULL,NULL);')
ORDER BY id;

-- Whole text: Variant only (Dynamic has no null marker there, so no Dynamic column in these two queries).
SELECT 'JSONStringsEachRow';
SELECT id, v, variantType(v), n
FROM format(JSONStringsEachRow, 'id Int32, v Variant(String, UInt64) DEFAULT \'d\', n Int32 DEFAULT 7',
    '{"id":"1","v":"NULL","n":"NULL"}')
ORDER BY id;

SELECT 'Freeform';
SELECT c0, v, variantType(v)
FROM format(Freeform, 'c0 String, v Variant(String, UInt64) DEFAULT \'d\'', 'app: NULL\n');
