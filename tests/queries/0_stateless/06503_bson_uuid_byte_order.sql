-- Check each direction independently against standard BSON subtype 4 bytes.
SELECT u FROM format(BSONEachRow, 'u UUID', x'1D000000057500100000000400112233445566778899AABBCCDDEEFF00');
SELECT hex(formatRowNoNewline('BSONEachRow', toUUID('00112233-4455-6677-8899-aabbccddeeff') AS u));

-- Nested `UUID` values use the same representation as top-level fields.
SELECT u[1] FROM format(BSONEachRow, 'u Array(UUID)', x'250000000475001D000000053000100000000400112233445566778899AABBCCDDEEFF0000');
SELECT hex(formatRowNoNewline('BSONEachRow', [toUUID('00112233-4455-6677-8899-aabbccddeeff')] AS u));

-- Compatibility selects both legacy directions before any explicit overrides.
SELECT toUInt8(getSetting('input_format_bson_uuid_legacy_byte_order')), toUInt8(getSetting('output_format_bson_uuid_legacy_byte_order'))
SETTINGS compatibility = '26.12';

-- Subtype 3 retains its existing byte order.
SELECT u FROM format(BSONEachRow, 'u UUID', x'1D00000005750010000000037766554433221100FFEEDDCCBBAA998800');

-- Read older ClickHouse files while continuing to write standard bytes.
SET input_format_bson_uuid_legacy_byte_order = 1;
SELECT u FROM format(BSONEachRow, 'u Nullable(UUID)', x'1D00000005750010000000047766554433221100FFEEDDCCBBAA998800');
SELECT hex(formatRowNoNewline('BSONEachRow', toUUID('00112233-4455-6677-8899-aabbccddeeff') AS u));

SET input_format_bson_uuid_legacy_byte_order = 0, output_format_bson_uuid_legacy_byte_order = 1;
SELECT u FROM format(BSONEachRow, 'u UUID', x'1D000000057500100000000400112233445566778899AABBCCDDEEFF00');
SELECT hex(formatRowNoNewline('BSONEachRow', toUUID('00112233-4455-6677-8899-aabbccddeeff') AS u));
