-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

SET format_schema_source = 'string';
SET format_schema_message_name = 'M';

-- Reading a value that does not fit a wide integer or `IPv4` column fails like for the other integer types.
SET format_schema = 'syntax = "proto3"; message M { int64 x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x UInt128', '\x08\x05');
SELECT * FROM format(ProtobufSingle, 'x UInt128', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt256', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt512', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int128', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01');
SELECT * FROM format(ProtobufSingle, 'x Nullable(UInt128)', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\xff\xff\xff\xff\x0f');
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\x80\x80\x80\x80\x10'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\xff\xff\xff\xff\xf7\xff\xff\xff\xff\x01'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt32', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01'); -- { serverError PROTOBUF_BAD_CAST }

-- `IPv4` accepts `[-2^31, 2^32)`: signed 32-bit fields hold the addresses from `128.0.0.0` up as negative numbers.
SET format_schema = 'syntax = "proto3"; message M { int32 x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\xff\xff\xff\xff\x0f');
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01');
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\x80\x80\x80\x80\xf8\xff\xff\xff\xff\x01');
SELECT * FROM format(Protobuf, 'x IPv4', (SELECT formatRow('Protobuf', toInt32(-2) AS x)));
SET format_schema = 'syntax = "proto3"; message M { sint32 x = 1; }';
SELECT * FROM format(Protobuf, 'x IPv4', (SELECT formatRow('Protobuf', toInt32(-2) AS x)));
SET format_schema = 'syntax = "proto3"; message M { sfixed32 x = 1; }';
SELECT * FROM format(Protobuf, 'x IPv4', (SELECT formatRow('Protobuf', toInt32(-2) AS x)));

-- An address round-trips through `sint32`, and the 64-bit ZigZag encoding older versions wrote still reads as the same address.
SET format_schema = 'syntax = "proto3"; message M { sint32 x = 1; }';
SELECT * FROM format(Protobuf, 'x IPv4', (SELECT formatRow('Protobuf', toIPv4('128.0.0.0') AS x)));
SELECT * FROM format(Protobuf, 'x IPv4', (SELECT formatRow('Protobuf', toIPv4('200.1.2.3') AS x)));
SELECT * FROM format(Protobuf, 'x IPv4', (SELECT formatRow('Protobuf', toIPv4('255.255.255.255') AS x)));
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x08\x86\x88\x88\x80\x19');

SET format_schema = 'syntax = "proto3"; message M { double x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int128', '\x09\x00\x00\x00\x00\x00\x00\xf0\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x IPv4', '\x09\x00\x00\x00\x00\x00\x00\xf0\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt128', '\x09\x00\x00\x00\x00\x00\x00\xe0\xbf');
SELECT * FROM format(ProtobufSingle, 'x UInt64', '\x09\x00\x00\x00\x00\x00\x00\xe0\xbf');
SELECT * FROM format(ProtobufSingle, 'x UInt128', '\x09\x00\x00\x00\x00\x00\x00\xf0\xbf'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int128', '\x09\x1d\x4a\x9c\xf4\x87\x82\x07\x48'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int128', '\x09\x1d\x4a\x9c\xf4\x87\x82\x07\xc8'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt128', '\x09\x1d\x4a\x9c\xf4\x87\x82\x07\x48'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int256', '\x09\x5f\xfb\xf0\x51\xef\xfc\x8a\x50'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int512', '\x09\xc3\xfc\x6f\x25\xd4\xc2\x26\x61'); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { float x = 1; }';
SELECT * FROM format(ProtobufSingle, 'x Int256', '\x0d\x00\x00\x20\x40');
SELECT * FROM format(ProtobufSingle, 'x Int256', '\x0d\x00\x00\x80\xff'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x UInt256', '\x0d\x00\x00\x80\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int512', '\x0d\x00\x00\x80\x7f'); -- { serverError PROTOBUF_BAD_CAST }
SELECT * FROM format(ProtobufSingle, 'x Int128', '\x0d\xe6\xb1\x61\x7f'); -- { serverError PROTOBUF_BAD_CAST }

-- The same for the default of an absent proto2 field.
SET format_schema = 'syntax = "proto2"; message M { optional int32 i = 1; optional int64 x = 2 [default = -1]; }';
SELECT * FROM format(ProtobufSingle, 'i Int32, x UInt128', '\x08\x01'); -- { serverError PROTOBUF_BAD_CAST }

-- Writing a wide integer that does not fit the field fails too.
SET format_schema = 'syntax = "proto3"; message M { uint64 x = 1; }';
SELECT hex(formatRow('Protobuf', toUInt128(5) AS x));
SELECT hex(formatRow('Protobuf', toUInt128('18446744073709551615') AS x));
SELECT hex(formatRow('Protobuf', toUInt128('18446744073709551621') AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toInt128(-1) AS x)); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { int64 x = 1; }';
SELECT hex(formatRow('Protobuf', toInt256(-1) AS x));
SELECT hex(formatRow('Protobuf', toUInt256('9223372036854775808') AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toInt256('9223372036854775808') AS x)); -- { serverError PROTOBUF_BAD_CAST }
SELECT hex(formatRow('Protobuf', toInt128('-9223372036854775809') AS x)); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; message M { float x = 1; }';
SELECT hex(formatRow('Protobuf', toUInt128('340282366920938463463374607431768211455') AS x)); -- { serverError PROTOBUF_BAD_CAST }

SET format_schema = 'syntax = "proto3"; enum E { A = 0; B = 1; } message M { E x = 1; }';
SELECT hex(formatRow('Protobuf', toUInt128(4294967297) AS x)); -- { serverError PROTOBUF_BAD_CAST }
