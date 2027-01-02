DROP TABLE IF EXISTS compact_sparse_null_map;

CREATE TABLE compact_sparse_null_map (id UInt64, n Nullable(UInt8), all_null Nullable(UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 1000,
         min_bytes_for_wide_part = 100000000,
         ratio_of_defaults_for_sparse_serialization = 0.5,
         nullable_serialization_version = 'allow_sparse',
         write_marks_for_substreams_in_compact_parts = 0;

INSERT INTO compact_sparse_null_map
SELECT number, if(number IN (0, 3, 9), toNullable(toUInt8(number)), NULL), NULL FROM numbers(10);

-- Without substream marks the reader extracts both null maps from the in-memory sparse columns.
SELECT id, n.null, all_null.null FROM compact_sparse_null_map ORDER BY id;

DROP TABLE compact_sparse_null_map;
