-- Tags: no-fasttest
-- Tag no-fasttest: uses Parquet

-- A default reads columns that the query does not select: they are read from the data too.
INSERT INTO FUNCTION file(currentDatabase() || '/05872_external.jsonl', JSONEachRow, 'external UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (1);
SELECT id, next FROM file(currentDatabase() || '/05872_external.jsonl', JSONEachRow, 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1');
SELECT next FROM file(currentDatabase() || '/05872_external.jsonl', JSONEachRow, 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1');
SELECT last FROM file(currentDatabase() || '/05872_external.jsonl', JSONEachRow, 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1, last UInt32 DEFAULT next * 2');

INSERT INTO FUNCTION file(currentDatabase() || '/05872_id.jsonl', JSONEachRow, 'id UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (7);
SELECT next FROM file(currentDatabase() || '/05872_id.jsonl', JSONEachRow, 'id UInt32 DEFAULT 5, next UInt32 DEFAULT id + 1');

-- Through a subcolumn.
INSERT INTO FUNCTION file(currentDatabase() || '/05872_tuple.jsonl', JSONEachRow, 't Tuple(x UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES (tuple(5));
SELECT next FROM file(currentDatabase() || '/05872_tuple.jsonl', JSONEachRow, 't Tuple(x UInt32), next UInt32 DEFAULT t.x + 1');

-- The default of a column read only for another default is evaluated only where that default needs it.
INSERT INTO FUNCTION file(currentDatabase() || '/05872_d.jsonl', JSONEachRow, 'd UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (100);
SELECT d FROM file(currentDatabase() || '/05872_d.jsonl', JSONEachRow, 'id UInt32 DEFAULT toUInt32(materialize(\'bad\')), d UInt32 DEFAULT id + 1');
SELECT next FROM file(currentDatabase() || '/05872_external.jsonl', JSONEachRow, 'id UInt32 DEFAULT toUInt32(materialize(\'bad\')), next UInt32 DEFAULT id + 1'); -- { serverError CANNOT_PARSE_TEXT }

-- Without defaults for omitted fields, the inputs of the defaults are not read.
INSERT INTO FUNCTION file(currentDatabase() || '/05872_bad.jsonl', JSONEachRow, 'id String') SETTINGS engine_file_truncate_on_insert = 1 VALUES ('bad');
SELECT d FROM file(currentDatabase() || '/05872_bad.jsonl', JSONEachRow, 'id UInt32, d UInt32 DEFAULT id + 1') SETTINGS input_format_defaults_for_omitted_fields = 0;

-- A requested tuple element and a default reading the whole tuple.
INSERT INTO FUNCTION file(currentDatabase() || '/05872_full.parquet', Parquet, 't Tuple(x UInt32, y UInt32), d UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES ((41, 42), 100);
INSERT INTO FUNCTION file(currentDatabase() || '/05872_no_d.parquet', Parquet, 't Tuple(x UInt32, y UInt32)') SETTINGS engine_file_truncate_on_insert = 1 VALUES ((41, 42));
SELECT t.x, d FROM file(currentDatabase() || '/05872_full.parquet', Parquet, 't Tuple(x UInt32, y UInt32), d UInt32 DEFAULT tupleElement(t, 2) + 1');
SELECT t.x, d FROM file(currentDatabase() || '/05872_no_d.parquet', Parquet, 't Tuple(x UInt32, y UInt32), d UInt32 DEFAULT tupleElement(t, 2) + 1');
SELECT d FROM file(currentDatabase() || '/05872_no_d.parquet', Parquet, 't Tuple(x UInt32, y UInt32), d UInt32 DEFAULT t.y + 1');

-- Through a `Nested` structure read as a whole.
INSERT INTO FUNCTION file(currentDatabase() || '/05872_e.jsonl', JSONEachRow, 'e UInt32') SETTINGS engine_file_truncate_on_insert = 1 VALUES (100);
SELECT d, e FROM file(currentDatabase() || '/05872_e.jsonl', JSONEachRow, '`n.a` Array(UInt32) DEFAULT [5], d UInt32 DEFAULT length(n), e UInt32 DEFAULT length(n.a)');
SELECT d FROM file(currentDatabase() || '/05872_e.jsonl', JSONEachRow, '`n.a` Array(UInt32) DEFAULT [5], d UInt32 DEFAULT length(n), e UInt32 DEFAULT length(n.a)');
