-- Tags: no-fasttest
-- Tag no-fasttest: MsgPack is not built in the fast test.

-- An explicit NULL read from BSONEachRow, MsgPack or XLSX into a Dynamic or Variant column with a DEFAULT is stored as NULL with
-- both values of input_format_null_as_default. A NULL into a column that cannot store NULL still gets its DEFAULT.

SET engine_file_truncate_on_insert = 1;
SET input_format_null_as_default = 1;
SET input_format_defaults_for_omitted_fields = 1;

DROP TABLE IF EXISTS src_06412;
CREATE TABLE src_06412 (id Int32, x Nullable(Int64), v Nullable(String), n Nullable(Int32), a Array(Nullable(Int64)), m Map(String, Nullable(Int64))) ENGINE = Memory;
INSERT INTO src_06412 VALUES (1, NULL, NULL, NULL, [NULL], map('k', NULL)), (2, NULL, NULL, 2, [], map());

INSERT INTO FUNCTION file(currentDatabase() || '_06412.bson', BSONEachRow) SELECT id, x, v, n FROM src_06412;
INSERT INTO FUNCTION file(currentDatabase() || '_06412.msgpack', MsgPack) SELECT id, x, v, n FROM src_06412;
INSERT INTO FUNCTION file(currentDatabase() || '_06412.xlsx', XLSX) SELECT id, x, v, n FROM src_06412 UNION ALL SELECT 3, 5, 'ab', 3;
INSERT INTO FUNCTION file(currentDatabase() || '_06412_nested.bson', BSONEachRow) SELECT id, a, m FROM src_06412;
INSERT INTO FUNCTION file(currentDatabase() || '_06412_nested.msgpack', MsgPack) SELECT id, a, m FROM src_06412;

SELECT 'BSONEachRow', id, x, dynamicType(x), v, variantType(v), n
FROM file(currentDatabase() || '_06412.bson', BSONEachRow, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7')
ORDER BY id;
SELECT 'BSONEachRow null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06412.bson', BSONEachRow, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'BSONEachRow nested null_as_default = 0', id, a, m
FROM file(currentDatabase() || '_06412_nested.bson', BSONEachRow, 'id Int32, a Array(Variant(String, Int64)), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'MsgPack', id, x, dynamicType(x), v, variantType(v), n
FROM file(currentDatabase() || '_06412.msgpack', MsgPack, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7')
ORDER BY id;
SELECT 'MsgPack null_as_default = 0', id, x, dynamicType(x), v, variantType(v), n
FROM file(currentDatabase() || '_06412.msgpack', MsgPack, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Nullable(Int32)')
ORDER BY id SETTINGS input_format_null_as_default = 0;
SELECT 'MsgPack nested null_as_default = 0', id, a, m
FROM file(currentDatabase() || '_06412_nested.msgpack', MsgPack, 'id Int32, a Array(Variant(String, Int64)), m Map(String, Dynamic)')
ORDER BY id SETTINGS input_format_null_as_default = 0;

SELECT 'XLSX', id, x, dynamicType(x), v, variantType(v), n
FROM file(currentDatabase() || '_06412.xlsx', XLSX, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\', n Int32 DEFAULT 7')
ORDER BY id;
SELECT 'XLSX null_as_default = 0', id, x, dynamicType(x), v, variantType(v)
FROM file(currentDatabase() || '_06412.xlsx', XLSX, 'id Int32, x Dynamic DEFAULT 42, v Variant(String, Int64) DEFAULT \'d\'')
ORDER BY id SETTINGS input_format_null_as_default = 0;

DROP TABLE src_06412;
