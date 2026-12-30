-- A flush of a `Buffer` table casts the columns whose types differ in the destination with the settings of the flush,
-- here the default ones.

-- A flush logs the conversions, and its failure when the table is dropped.
SET send_logs_level = 'fatal';

DROP TABLE IF EXISTS buf_json, buf_enum, dst_json, dst_enum;

-- A literal path next to the paths under it is valid by default.
CREATE TABLE dst_json (id UInt64, j JSON(max_dynamic_paths = 64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE buf_json (id UInt64, j JSON)
ENGINE = Buffer(currentDatabase(), dst_json, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

INSERT INTO buf_json VALUES (2, '{"a": 1}');
INSERT INTO buf_json VALUES (1, '{"exception": "x", "exception.message": "y"}');
-- The last flush: the rows it fails to write are lost.
DROP TABLE buf_json;
SELECT * FROM dst_json ORDER BY id;

-- A number that is not an element of the `Enum` is rejected and stays in the buffer.
CREATE TABLE dst_enum (x Enum8('one' = 1)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE buf_enum (x UInt8)
ENGINE = Buffer(currentDatabase(), dst_enum, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

INSERT INTO buf_enum VALUES (2);
OPTIMIZE TABLE buf_enum; -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
SELECT count() FROM dst_enum;
SELECT x FROM buf_enum;

DROP TABLE buf_enum, dst_enum, dst_json;
