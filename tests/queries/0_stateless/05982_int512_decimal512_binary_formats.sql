-- Tags: no-fasttest
-- no-fasttest: the formats here are not built in the fast test.

-- The 512-bit types in the formats which store them as binary data: every format reads back what it wrote.

SET engine_file_truncate_on_insert = 1;

DROP TABLE IF EXISTS t_wide_binary;
CREATE TABLE t_wide_binary (i Int512, u UInt512, d Decimal(153, 100)) ENGINE = Memory;
INSERT INTO t_wide_binary
SELECT
    if(number % 2 = 0, 1, -1) * (bitShiftLeft(toInt512(1), 509) + number),
    bitShiftLeft(toUInt512(1), 511) + number,
    CAST(concat(if(number % 2 = 0, '', '-'), repeat('9', 52), toString(number), '.', repeat('0', 99), '7') AS Decimal(153, 100))
FROM numbers(10);

SELECT '-- Parquet';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.parquet', Parquet, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.parquet', Parquet, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));
DESCRIBE file(currentDatabase() || '_wide.parquet', Parquet) SETTINGS schema_inference_make_columns_nullable = 0;
-- A decimal of more than 76 digits is read by its own type without a hint.
SELECT (SELECT groupArray(d) FROM (SELECT d FROM file(currentDatabase() || '_wide.parquet', Parquet) ORDER BY d)) = (SELECT groupArray(d) FROM (SELECT d FROM t_wide_binary ORDER BY d));
SELECT count() FROM file(currentDatabase() || '_wide.parquet', Parquet, 'i Int512, u UInt512, d Decimal(153, 100)') WHERE d > 0 AND u > bitShiftLeft(toUInt512(1), 511) + 4;

-- A decimal without a fractional part is read as a 512-bit integer directly, if the structure asks for it.
INSERT INTO FUNCTION file(currentDatabase() || '_wide_whole.parquet', Parquet, 'd Decimal(153, 0)')
SELECT CAST(concat(if(number % 2 = 0, '', '-'), repeat('9', 150), toString(number)) AS Decimal(153, 0)) FROM numbers(10);
SELECT toTypeName(d), count(), countIf(d > 0), min(d) = toInt512(concat('-', repeat('9', 150), '9')), max(d) = toInt512(concat(repeat('9', 150), '8'))
FROM file(currentDatabase() || '_wide_whole.parquet', Parquet, 'd Int512') GROUP BY toTypeName(d);
SELECT count() FROM file(currentDatabase() || '_wide_whole.parquet', Parquet, 'd Int512') WHERE d > 0;
SELECT max(d) FROM file(currentDatabase() || '_wide_whole.parquet', Parquet, 'd UInt512'); -- { serverError VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE }
INSERT INTO FUNCTION file(currentDatabase() || '_wide_positive.parquet', Parquet, 'd Decimal(153, 0)')
SELECT CAST(concat(repeat('9', 150), toString(number)) AS Decimal(153, 0)) FROM numbers(10);
SELECT toTypeName(d), count(), max(d) = toUInt512(concat(repeat('9', 150), '9'))
FROM file(currentDatabase() || '_wide_positive.parquet', Parquet, 'd UInt512') GROUP BY toTypeName(d);

SELECT '-- ORC';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.orc', ORC, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.orc', ORC, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));

SELECT '-- Arrow';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.arrow', Arrow, 'i Int512, u UInt512') SELECT i, u FROM t_wide_binary;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.arrow', Arrow, 'i Int512, u UInt512') ORDER BY u)) = (SELECT groupArray((i, u)) FROM (SELECT * FROM t_wide_binary ORDER BY u));
DESCRIBE file(currentDatabase() || '_wide.arrow', Arrow) SETTINGS schema_inference_make_columns_nullable = 0;
-- Arrow has no decimal of 512 bits, so the values are written as an opaque binary column.
INSERT INTO FUNCTION file(currentDatabase() || '_wide_decimal.arrow', Arrow, 'd Decimal(153, 100)') SELECT d FROM t_wide_binary;
SELECT (SELECT groupArray(d) FROM (SELECT d FROM file(currentDatabase() || '_wide_decimal.arrow', Arrow, 'd Decimal(153, 100)') ORDER BY d)) = (SELECT groupArray(d) FROM (SELECT d FROM t_wide_binary ORDER BY d));
INSERT INTO FUNCTION file(currentDatabase() || '_wide_decimal_strict.arrow', Arrow, 'd Decimal(153, 100)') SELECT d FROM t_wide_binary SETTINGS output_format_arrow_unsupported_types = 'throw'; -- { serverError NOT_IMPLEMENTED }

SELECT '-- Avro';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.avro', Avro, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.avro', Avro, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));

SELECT '-- BSONEachRow';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.bson', BSONEachRow, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.bson', BSONEachRow, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));

SELECT '-- MsgPack';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.msgpack', MsgPack, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.msgpack', MsgPack, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));

SELECT '-- CapnProto';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.capnp', CapnProto, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary SETTINGS format_capn_proto_use_autogenerated_schema = 1;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.capnp', CapnProto, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u SETTINGS format_capn_proto_use_autogenerated_schema = 1)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));

SELECT '-- Protobuf';
INSERT INTO FUNCTION file(currentDatabase() || '_wide.protobuf', Protobuf, 'i Int512, u UInt512, d Decimal(153, 100)') SELECT i, u, d FROM t_wide_binary SETTINGS format_protobuf_use_autogenerated_schema = 1;
SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM file(currentDatabase() || '_wide.protobuf', Protobuf, 'i Int512, u UInt512, d Decimal(153, 100)') ORDER BY u SETTINGS format_protobuf_use_autogenerated_schema = 1)) = (SELECT groupArray((i, u, d)) FROM (SELECT * FROM t_wide_binary ORDER BY u));

DROP TABLE t_wide_binary;
