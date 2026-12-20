-- Tags: no-fasttest
-- no-fasttest: the ORC format is not available in fasttest builds

-- The null map of an ORC struct requested by name next to one of its members.

SET engine_file_truncate_on_insert = 1;
SET allow_experimental_nullable_tuple_type = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06017.orc', ORC)
SELECT
    number::Int32 AS id,
    [tuple(7, tuple(8)), NULL, tuple(NULL, NULL)][number + 1]::Nullable(Tuple(x Nullable(Int32), t Nullable(Tuple(y Nullable(Int32))))) AS s
FROM numbers(3);

SELECT * FROM file(currentDatabase() || '_06017.orc', ORC, 'id Int32, `s.x` Nullable(Int32), `s.null` UInt8') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06017.orc', ORC, 'id Int32, `s.t.y` Nullable(Int32), `s.t.null` UInt8') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06017.orc', ORC, 'id Int32, `s.x` Nullable(Int32), `s.null` UInt8, `s.z` Nullable(Int32)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06017.orc', ORC, 'id Int32, `S.X` Nullable(Int32), `S.null` UInt8') ORDER BY id SETTINGS input_format_orc_case_insensitive_column_matching = 1;
