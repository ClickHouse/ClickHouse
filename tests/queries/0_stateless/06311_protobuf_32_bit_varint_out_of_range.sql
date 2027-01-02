-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

-- Writing a value that does not fit a 32-bit varint field fails like `fixed32` and `sfixed32` do.
SET format_schema = 'syntax = "proto3"; message M { uint32 x = 1; }';
SELECT hex(formatRow('Protobuf', toUInt64(4294967295) AS x));
SELECT hex(formatRow('Protobuf', toUInt64(4294967296) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toUInt64(4294967297) AS x)); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { int32 x = 1; }';
SELECT hex(formatRow('Protobuf', toInt64(2147483647) AS x));
SELECT hex(formatRow('Protobuf', toInt64(-2147483648) AS x));
SELECT hex(formatRow('Protobuf', toUInt64(4294967297) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toInt64(2147483648) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toInt64(-2147483649) AS x)); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { sint32 x = 1; }';
SELECT hex(formatRow('Protobuf', toInt64(2147483647) AS x));
SELECT hex(formatRow('Protobuf', toInt64(-2147483648) AS x));
SELECT hex(formatRow('Protobuf', toInt64(2147483648) AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toInt64(-2147483649) AS x)); -- { serverError PROTOBUF_BAD_CAST }

-- The minimum is exact in `Float32`.
SET format_schema = 'syntax = "proto3"; message M { int32 x = 1; }';
SELECT hex(formatRow('Protobuf', toFloat32(-2147483648) AS x));
SET format_schema = 'syntax = "proto3"; message M { sint32 x = 1; }';
SELECT hex(formatRow('Protobuf', toFloat32(-2147483648) AS x));

-- An address is written to a signed 32-bit field as the `Int32` with the same bits, and read back.
SET format_schema = 'syntax = "proto3"; message M { int32 x = 1; }';
SELECT hex(formatRow('Protobuf', toIPv4('200.1.2.3') AS x));
SELECT * FROM format(Protobuf, 'x IPv4', unhex('0B08838484C0FCFFFFFFFF01'));
SET format_schema = 'syntax = "proto3"; message M { sint32 x = 1; }';
SELECT hex(formatRow('Protobuf', toIPv4('200.1.2.3') AS x));
SELECT * FROM format(Protobuf, 'x IPv4', unhex('0608F9F7F7FF06'));
SET format_schema = 'syntax = "proto3"; message M { sfixed32 x = 1; }';
SELECT hex(formatRow('Protobuf', toIPv4('200.1.2.3') AS x));
SELECT * FROM format(Protobuf, 'x IPv4', unhex('050D030201C8'));

-- 64-bit fields still take these values.
SET format_schema = 'syntax = "proto3"; message M { uint64 u = 1; int64 i = 2; sint64 s = 3; }';
SELECT hex(formatRow('Protobuf', toUInt64(4294967297) AS u, toInt64(-2147483649) AS i, toInt64(2147483648) AS s));
