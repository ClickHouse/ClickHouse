-- JSON `null` in a Float element of a composite type must be read as `nan` also when the element
-- is created as `ColumnSparse` from the destination table's serialization hints. Issue #111917.

DROP TABLE IF EXISTS json_nan_sparse;

CREATE TABLE json_nan_sparse (id UInt64, p Point)
ENGINE = MergeTree ORDER BY id
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5;

INSERT INTO json_nan_sparse SELECT number, (0., 0.) FROM numbers(1000);

SELECT column, subcolumns.names, subcolumns.serializations FROM system.parts_columns
WHERE database = currentDatabase() AND table = 'json_nan_sparse' AND active AND column = 'p';

INSERT INTO json_nan_sparse SETTINGS enable_parsing_to_custom_serialization = 1 FORMAT JSONEachRow {"id":1001,"p":[11,null]} {"id":1002,"p":[null,12]};

SELECT id, p FROM json_nan_sparse WHERE id > 1000 ORDER BY id;

DROP TABLE json_nan_sparse;
