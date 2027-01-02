CREATE TABLE sparse_nullable (k Nullable(UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1,
         nullable_serialization_version = 'allow_sparse',
         min_bytes_for_wide_part = 0;
CREATE TABLE dynamic_key (k Dynamic) ENGINE = Memory;
INSERT INTO sparse_nullable VALUES (1), (6), (NULL);
INSERT INTO dynamic_key VALUES (NULL), (1::UInt64);
SELECT countIf(s.k <= d.k) FROM sparse_nullable AS s CROSS JOIN dynamic_key AS d;
SELECT countIf(d.k >= s.k) FROM sparse_nullable AS s CROSS JOIN dynamic_key AS d;
DROP TABLE dynamic_key;
DROP TABLE sparse_nullable;
