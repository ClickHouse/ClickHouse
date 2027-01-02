-- Tags: no-fasttest
-- no-fasttest: ORC is not available in fasttest builds

-- ORC stores `IPv4` as `int`, and `IPv6` and big integers as raw bytes in `binary`, so the requested type has to decode
-- them, also when it is `LowCardinality`.

SET engine_file_truncate_on_insert = 1, allow_suspicious_low_cardinality_types = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv4 Nullable(IPv4), ipv6 Nullable(IPv6), i128 Nullable(Int128), u128 Nullable(UInt128), i256 Nullable(Int256), u256 Nullable(UInt256), i512 Nullable(Int512), u512 Nullable(UInt512)') VALUES
    (1, '200.1.2.3', '2001:db8::1', '-170141183460469231731687303715884105728', '340282366920938463463374607431768211455', '-12345678901234567890123456789012345678901234567890', '115792089237316195423570985008687907853269984665640564039457584007913129639935', '-5', '13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095'),
    (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (3, '1.2.3.4', '::1', '5', '6', '7', '8', '9', '10');

SELECT 'LowCardinality(Nullable(T))';
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv4 LowCardinality(Nullable(IPv4))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv6 LowCardinality(Nullable(IPv6))') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, i128 LowCardinality(Nullable(Int128)), u128 LowCardinality(Nullable(UInt128)), i256 LowCardinality(Nullable(Int256)), u256 LowCardinality(Nullable(UInt256)), i512 LowCardinality(Nullable(Int512)), u512 LowCardinality(Nullable(UInt512))') ORDER BY id;

SELECT 'LowCardinality(T)';
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv4 LowCardinality(IPv4)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv6 LowCardinality(IPv6)') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, i128 LowCardinality(Int128), u128 LowCardinality(UInt128), i256 LowCardinality(Int256), u256 LowCardinality(UInt256), i512 LowCardinality(Int512), u512 LowCardinality(UInt512)') ORDER BY id;

SELECT 'NULL and the column default';
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv6 LowCardinality(IPv6) DEFAULT \'::9\'') ORDER BY id;
SELECT * FROM file(currentDatabase() || '_06445_types.orc', ORC, 'id UInt8, ipv6 LowCardinality(IPv6)') ORDER BY id SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

SELECT 'containers';
INSERT INTO FUNCTION file(currentDatabase() || '_06445_containers.orc', ORC, 'a Array(LowCardinality(Nullable(IPv6))), m Map(LowCardinality(IPv4), LowCardinality(Nullable(Int128))), t Tuple(x LowCardinality(IPv4), y LowCardinality(Nullable(UInt256))), n Nested(p LowCardinality(IPv4), q LowCardinality(Nullable(IPv6))), v Variant(IPv6, UInt8)')
SELECT ['::1', NULL], map('200.1.2.3', -5, '1.2.3.4', NULL), ('1.2.3.4', 5), ['1.2.3.4', '200.1.2.3'], ['::1', NULL], '::1'::IPv6;
SELECT a FROM file(currentDatabase() || '_06445_containers.orc', ORC, 'a Array(LowCardinality(Nullable(IPv6)))');
SELECT m FROM file(currentDatabase() || '_06445_containers.orc', ORC, 'm Map(LowCardinality(IPv4), LowCardinality(Nullable(Int128)))');
SELECT t FROM file(currentDatabase() || '_06445_containers.orc', ORC, 't Tuple(x LowCardinality(IPv4), y LowCardinality(Nullable(UInt256)))');
SELECT `t.x` FROM file(currentDatabase() || '_06445_containers.orc', ORC, '`t.x` LowCardinality(IPv4)');
SELECT `n.p` FROM file(currentDatabase() || '_06445_containers.orc', ORC, '`n.p` Array(LowCardinality(IPv4))');
SELECT `n.q` FROM file(currentDatabase() || '_06445_containers.orc', ORC, '`n.q` Array(LowCardinality(Nullable(IPv6)))');
SELECT v, variantType(v) FROM file(currentDatabase() || '_06445_containers.orc', ORC, 'v Variant(LowCardinality(IPv6), UInt8)');

SELECT 'text of 16 characters in a string column';
INSERT INTO FUNCTION file(currentDatabase() || '_06445_text.orc', ORC, 'ip String, n String') SELECT '2001:db8::123:45', '1234567890123456';
SELECT ip FROM file(currentDatabase() || '_06445_text.orc', ORC, 'ip LowCardinality(IPv6)');
SELECT n FROM file(currentDatabase() || '_06445_text.orc', ORC, 'n LowCardinality(Int128)');

SELECT 'text and values of another width in a binary column';
INSERT INTO FUNCTION file(currentDatabase() || '_06445_binary_text.orc', ORC, 'ip String, n String') SELECT '::1', '123' SETTINGS output_format_orc_string_as_string = 0;
SELECT ip FROM file(currentDatabase() || '_06445_binary_text.orc', ORC, 'ip LowCardinality(IPv6)');
SELECT n FROM file(currentDatabase() || '_06445_binary_text.orc', ORC, 'n LowCardinality(Int128)'); -- { serverError INCORRECT_DATA }
SELECT u256 FROM file(currentDatabase() || '_06445_types.orc', ORC, 'u256 LowCardinality(Nullable(Int128))'); -- { serverError INCORRECT_DATA }

SELECT 'text of 16 characters in a binary column is read as the plain types read it';
INSERT INTO FUNCTION file(currentDatabase() || '_06445_binary_text16.orc', ORC, 'ip String, n String') SELECT '2001:db8::123:45', '1234567890123456' SETTINGS output_format_orc_string_as_string = 0;
SELECT (SELECT ip FROM file(currentDatabase() || '_06445_binary_text16.orc', ORC, 'ip LowCardinality(IPv6)')) = (SELECT ip FROM file(currentDatabase() || '_06445_binary_text16.orc', ORC, 'ip IPv6'));
SELECT (SELECT n FROM file(currentDatabase() || '_06445_binary_text16.orc', ORC, 'n LowCardinality(Int128)')) = (SELECT n FROM file(currentDatabase() || '_06445_binary_text16.orc', ORC, 'n Int128'));
