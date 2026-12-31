-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A `Tuple` field named `size0` of a `Nested` member added later is not the shared array sizes:
-- it is filled with defaults instead of being read from the stored sibling.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS nested_defaults;
CREATE TABLE nested_defaults
(
    id UInt64,
    `n.a` Array(Tuple(size0 UInt64))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_parquet_part = 1;

INSERT INTO nested_defaults VALUES (1, [(11), (12)]), (2, [(13)]);
SYSTEM STOP MERGES nested_defaults;
ALTER TABLE nested_defaults ADD COLUMN `n.b` Array(Tuple(size0 UInt64));

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 'nested_defaults' AND active;
SELECT id, n.b, n.b.size0 FROM nested_defaults ORDER BY id;
SELECT id, n.b.size0 FROM nested_defaults ORDER BY id;
SELECT id, n.a.size0, length(n.b) FROM nested_defaults ORDER BY id;

DROP TABLE nested_defaults;
