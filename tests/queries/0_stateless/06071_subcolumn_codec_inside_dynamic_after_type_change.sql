-- A codec declared for a subcolumn needs a subcolumn whose streams the schema knows: it "must exist in the
-- type of the column and cannot be inside a `JSON`, `Dynamic` or `Variant` value"
-- (docs/reference/statements/create/table.mdx, "Codecs for subcolumns").
-- `CREATE TABLE` can only name a subcolumn that the schema registers, which for those types are the typed
-- paths of a `JSON` and the elements of a `Variant`. A type change re-validates the declarations of the
-- column against the new type, so it is the way a declaration reaches a path of a `JSON` value that is not
-- a typed path, or the value of a `Dynamic` column.

SET enable_subcolumn_codecs = 1;
SET enable_json_type = 1;
SET enable_dynamic_type = 1;
SET enable_variant_type = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS t_codec_json;
DROP TABLE IF EXISTS t_codec_dynamic;
DROP TABLE IF EXISTS t_codec_variant;

-- `b` is an element of a `Tuple`, so it has streams of its own and takes a codec.
CREATE TABLE t_codec_json (id UInt64, c Tuple(b UInt8), CODEC c.b (ZSTD(1))) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_codec_json VALUES (1, tuple(7)), (2, tuple(8));

-- In a `JSON` value `b` is a dynamic path: its streams are not known from the schema.
ALTER TABLE t_codec_json MODIFY COLUMN c JSON; -- { serverError BAD_ARGUMENTS }

-- The element of these two is named `String`, so the declaration lands on the value of the `Dynamic`
-- column and on the `String` element of the `Variant` value.
CREATE TABLE t_codec_dynamic (id UInt64, c Tuple(`String` UInt8), CODEC c.String (LZ4)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_codec_dynamic MODIFY COLUMN c Dynamic; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t_codec_variant (id UInt64, c Tuple(`String` UInt8), CODEC c.String (LZ4)) ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_codec_variant MODIFY COLUMN c Variant(String, UInt8); -- { serverError BAD_ARGUMENTS }

-- A rejected `ALTER` leaves the type and the declaration as they were.
SELECT 'rejected';
SELECT table, type, subcolumn_codecs FROM system.columns
WHERE database = currentDatabase() AND name = 'c' ORDER BY table;
SELECT count(), sum(c.b) FROM t_codec_json;

-- A type change that keeps the subcolumn outside a dynamic type is accepted, with its codec and its data.
SELECT 'accepted';
ALTER TABLE t_codec_json MODIFY COLUMN c Tuple(b UInt16);
SELECT type, subcolumn_codecs FROM system.columns
WHERE database = currentDatabase() AND table = 't_codec_json' AND name = 'c';
SELECT count(), sum(c.b) FROM t_codec_json;

DROP TABLE t_codec_json;
DROP TABLE t_codec_dynamic;
DROP TABLE t_codec_variant;
