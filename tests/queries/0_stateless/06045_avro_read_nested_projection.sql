-- Tags: no-fasttest
-- Avro is not included in the Fast test build.

SET flatten_nested = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_avro_nested_projection.avro', Avro)
SELECT n::Nested(a UInt32, b String, c UInt32) AS n, tail
FROM values('n Array(Tuple(UInt32, String, UInt32)), tail UInt32',
    ([(1, 'aa', 10), (2, 'bbb', 20)], 100),
    ([], 200),
    ([(3, 'c', 30)], 300))
SETTINGS engine_file_truncate_on_insert = 1;

SELECT n.a, tail
FROM file(currentDatabase() || '_avro_nested_projection.avro', Avro, 'n Nested(a UInt32, b String, c UInt32), tail UInt32')
ORDER BY tail;

SELECT n.c, tail
FROM file(currentDatabase() || '_avro_nested_projection.avro', Avro, 'n Nested(a UInt32, b String, c UInt32), tail UInt32')
ORDER BY tail;

SELECT n.c, n.a, tail
FROM file(currentDatabase() || '_avro_nested_projection.avro', Avro, 'n Nested(a UInt32, b String, c UInt32), tail UInt32')
ORDER BY tail;
