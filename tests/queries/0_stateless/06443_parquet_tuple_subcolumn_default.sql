SET engine_file_truncate_on_insert = 1;
SET input_format_parquet_allow_missing_columns = 1;
SET input_format_defaults_for_omitted_fields = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06443_missing.parquet', Parquet, 'id UInt32')
VALUES (41);

SELECT t FROM file(currentDatabase() || '_06443_missing.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32) DEFAULT tuple(toUInt32(42))');

SELECT t.x FROM file(currentDatabase() || '_06443_missing.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32) DEFAULT tuple(toUInt32(42))');

-- Keep the dependency in the projection.
SELECT id, t.y FROM file(currentDatabase() || '_06443_missing.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32, y UInt32) DEFAULT tuple(id, id + 2)');

INSERT INTO FUNCTION file(currentDatabase() || '_06443_present.parquet', Parquet, 'id UInt32, t Tuple(x UInt32, y UInt32)')
VALUES (41, (7, 8));

SELECT id, t.y FROM file(currentDatabase() || '_06443_present.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32, y UInt32) DEFAULT tuple(id, id + 2)');

-- A missing field of a stored tuple gets its type default, just as in a whole-tuple read.
SELECT t FROM file(currentDatabase() || '_06443_present.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32, y UInt32, z UInt32) DEFAULT tuple(41, 42, 43)');

SELECT t.z FROM file(currentDatabase() || '_06443_present.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32, y UInt32, z UInt32) DEFAULT tuple(41, 42, 43)');

-- Both projected elements use the same parent default.
SELECT t.x, t.y FROM file(currentDatabase() || '_06443_missing.parquet', Parquet,
    'id UInt32, t Tuple(x UInt32, y UInt32) DEFAULT tuple(42, 43)');
