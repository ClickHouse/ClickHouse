-- https://github.com/ClickHouse/ClickHouse/issues/147185
SET engine_file_truncate_on_insert = 1, format_custom_escaping_rule = 'CSV',
    use_cache_for_count_from_files = 0, optimize_count_from_files = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_tuple.csv', CustomSeparatedWithNames, 'a UInt8, t Tuple(String, String)')
SELECT number, ('x', 'y') FROM numbers(2);

SELECT a FROM file(currentDatabase() || '_tuple.csv', CustomSeparatedWithNames, 'a UInt8, t Tuple(String, String)') ORDER BY a;
SELECT count() FROM file(currentDatabase() || '_tuple.csv', CustomSeparatedWithNames, 'a UInt8, t Tuple(String, String)');

-- Skip a nested `Tuple` before the projected column, including a quoted comma.
INSERT INTO FUNCTION file(currentDatabase() || '_nested.csv', CustomSeparatedWithNames, 't Tuple(Tuple(String, String), String), a UInt8')
SELECT (('x,y', 'z'), 'w'), number FROM numbers(2);

SELECT a FROM file(currentDatabase() || '_nested.csv', CustomSeparatedWithNames, 't Tuple(Tuple(String, String), String), a UInt8') ORDER BY a;

-- The unquoted number ends at the comma. The tab inside the quoted string belongs to the same `Tuple`.
INSERT INTO FUNCTION file(currentDatabase() || '_mixed.csv', CustomSeparatedWithNames, 't Tuple(UInt8, String), a UInt8')
SELECT (1, 'x\ty'), number FROM numbers(2);

SELECT a FROM file(currentDatabase() || '_mixed.csv', CustomSeparatedWithNames, 't Tuple(UInt8, String), a UInt8') ORDER BY a;
SELECT count() FROM file(currentDatabase() || '_mixed.csv', CustomSeparatedWithNames, 't Tuple(UInt8, String), a UInt8');

-- An unquoted scalar can end in a comma or contain a comma followed by a literal quote.
INSERT INTO FUNCTION file(currentDatabase() || '_scalar.tsv', TabSeparatedWithNames, 's String, a UInt8, b String')
SELECT if(number = 0, 'x,', 'x,"foo'), number, 'y,' FROM numbers(2);

SELECT * FROM file(currentDatabase() || '_scalar.tsv', CustomSeparatedWithNames, 's String, a UInt8, b String') ORDER BY a;
SELECT a FROM file(currentDatabase() || '_scalar.tsv', CustomSeparatedWithNames, 's String, a UInt8, b String') ORDER BY a;

-- Scalar files still support column selection by name during union schema inference.
INSERT INTO FUNCTION file(currentDatabase() || '_union.csv', CustomSeparatedWithNames, 'a UInt8, b UInt8')
SELECT 42, 7;

SELECT a FROM file(currentDatabase() || '_union.csv', CustomSeparatedWithNames)
SETTINGS schema_inference_mode = 'union';

-- Retaining the tuple type must not force conversion of an unrelated scalar.
INSERT INTO FUNCTION file(currentDatabase() || '_skip.csv', CustomSeparatedWithNames, 'a UInt8, t Tuple(String, String), b String')
SELECT 7, ('x', 'y'), 'not a number';

SELECT a FROM file(currentDatabase() || '_skip.csv', CustomSeparatedWithNames, 'a UInt8, t Tuple(String, String), b UInt8');
SELECT a FROM file(currentDatabase() || '_skip.csv', customseparatedwithnames, 'a UInt8, t Tuple(String, String), b Tuple(UInt8)');
