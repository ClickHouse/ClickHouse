-- The result of `reinterpret` does not depend on the byte order of the platform.
-- On big-endian platforms the conversions to and from `FixedString` returned the rows of a block in the reverse order,
-- took the wrong bytes when the sizes differ, and reversed the bytes of `FixedString` and `IPv6` values.

SELECT 'A number to FixedString';
SELECT hex(reinterpretAsFixedString(toUInt16(number + 258))), hex(reinterpretAsFixedString(toUInt64(number + 258))) FROM numbers(3);
SELECT hex(reinterpretAsFixedString(toDate('2026-01-01') + number)), hex(reinterpretAsFixedString(toDateTime('2026-01-01 00:00:00', 'UTC') + number)), hex(reinterpretAsFixedString(toDecimal64(number + 1.5, 2))) FROM numbers(2);
SELECT hex(reinterpretAsFixedString(toFloat32(number + 0.5))), hex(reinterpretAsFixedString(toInt128(number) - 2)) FROM numbers(3);

SELECT 'A number to FixedString of another size';
SELECT hex(reinterpret(toUInt32(number + 258), 'FixedString(2)')), hex(reinterpret(toUInt16(number + 258), 'FixedString(4)')) FROM numbers(3);

SELECT 'FixedString to a number';
SELECT reinterpretAsUInt16(materialize(toFixedString(char(1 + number, 2), 2))) FROM numbers(3);
SELECT reinterpretAsUInt32(materialize(toFixedString(char(1 + number, 2, 3, 4, 5, 6, 7, 8), 8))), reinterpretAsUInt64(materialize(toFixedString(char(1 + number, 2), 2))) FROM numbers(3);
SELECT reinterpretAsUInt32(toFixedString(char(1, 2, 3, 4, 5, 6, 7, 8), 8)), reinterpretAsUInt64(toFixedString(char(1, 2), 2));
SELECT reinterpretAsUUID(materialize(toFixedString(unhex('000102030405060708090a0b0c0d0e0f'), 16))) FROM numbers(2);

SELECT 'FixedString and IPv6 are sequences of bytes';
SELECT hex(reinterpretAsFixedString(materialize(toFixedString(char(1 + number, 2, 3), 3)))) FROM numbers(3);
SELECT hex(reinterpret(materialize(toFixedString(char(1 + number, 2, 3), 3)), 'FixedString(5)')), hex(reinterpret(materialize(toFixedString(char(1 + number, 2, 3), 3)), 'FixedString(2)')) FROM numbers(3);
SELECT hex(reinterpretAsString(materialize(toFixedString(char(1 + number, 2, 0, 0), 4)))) FROM numbers(2);
SELECT hex(reinterpretAsFixedString(toIPv6('1:2::1.2.3.4'))), hex(reinterpretAsString(toIPv6('::1.2.3.4'))), hex(reinterpretAsFixedString(toIPv4('1.2.3.4')));

SELECT 'There and back';
SELECT reinterpretAsUInt32(reinterpretAsFixedString(toUInt32(number + 258))), reinterpretAsFloat32(reinterpretAsFixedString(toFloat32(number + 0.5))) FROM numbers(3);
