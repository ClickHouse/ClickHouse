-- The structs of this dataset have a field named `null`, which a named `Tuple` cannot have:
--     s: struct<null: int32 not null, b: string> not null
--     nested: struct<x: int32 not null, inner: struct<null: int64> not null> not null
-- Such a struct is read as an unnamed `Tuple`, whose elements are matched with the fields of the struct by position.

DROP TABLE IF EXISTS lance_local_struct_positional;

SELECT toTypeName(s), toTypeName(nested)
FROM lanceLocal('tests/queries/0_stateless/data_lance/struct_positional.lance')
LIMIT 1
SETTINGS print_pretty_type_names = 0;

SELECT id, s, nested
FROM lanceLocal('tests/queries/0_stateless/data_lance/struct_positional.lance')
ORDER BY id;

CREATE TABLE lance_local_struct_positional
ENGINE = LanceLocal('tests/queries/0_stateless/data_lance/struct_positional.lance');

SELECT id, s, nested FROM lance_local_struct_positional ORDER BY id;
SELECT s.1, s.2, nested.x, nested.inner FROM lance_local_struct_positional ORDER BY id;
SELECT id FROM lance_local_struct_positional WHERE s.1 > 7 ORDER BY id;
SELECT id, nested.inner.1 FROM lance_local_struct_positional WHERE nested.inner.1 IS NULL OR s.2 = 'c' ORDER BY id;

DROP TABLE lance_local_struct_positional;
