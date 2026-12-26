#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The message `BloomFilter` of the ORC v1 specification (https://orc.apache.org/specification/ORCv1/) holds two
# bitsets: the legacy `repeated fixed64 bitset = 2` and `optional bytes utf8bitset = 3`. Writers emit `utf8bitset`,
# so a written file never shows the reader `bitset` in either of its two wire forms (protobuf packs a repeated
# fixed64 field into one length delimited field, but it may also arrive unpacked, one FIXED64 value per field),
# and never shows it a field of the index that it does not know.
# The bloom filter entry of a committed fixture (one Float64 column f with the values 0.0, 1.0 and 2.0, written by
# PyArrow without compression) is rewritten here in place, keeping every length in the file, so that its one
# BLOOM_FILTER_UTF8 stream carries each of those encodings.
# Only a filter that has a `utf8bitset` is used for pruning, so in the three accepted cases the bloom filter prunes
# nothing and the counts are the plain result of the WHERE: f = 1.0 matches one row, f = 5.0 matches no row.
# A bitset whose length is not a multiple of 8 is not a sequence of fixed64 values and is rejected.

for variant in packed unpacked unknown_field malformed
do
    python3 - "$CUR_DIR/data_orc/bloom_filter_positive_zero.orc" \
        "$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_$variant.orc" "$variant" <<'EOF'
import sys
src, dst, variant = sys.argv[1], sys.argv[2], sys.argv[3]
data = bytearray(open(src, 'rb').read())
# One entry: tag(0a) len(95 0e = 1813) { num_hash_functions = 1 (08 01), utf8bitset tag(1a) len(90 0e = 1808) }
pat = bytes([0x0a, 0x95, 0x0e, 0x08, 0x01, 0x1a, 0x90, 0x0e])
off = data.find(pat)
assert off >= 0 and data.find(pat, off + 1) < 0, 'the bloom filter entry of the fixture is missing or not unique'
tag = off + 5                  # the tag byte of the utf8bitset field
end = tag + 3 + 1808           # the end of the utf8bitset field
if variant == 'packed':        # field 2, length delimited, 1808 = 226 * 8
    data[tag] = 0x12
elif variant == 'unpacked':    # field 2, one FIXED64 value, then 1799 bytes of an unknown field 4
    data[tag:end] = bytes([0x11]) + bytes(8) + bytes([0x22, 0x87, 0x0e]) + bytes(1799)
elif variant == 'unknown_field':   # the entry becomes a field 2 of the index, which the reader does not know
    data[off] = 0x12
elif variant == 'malformed':   # field 2, length delimited, length 1806 is not a multiple of 8
    data[tag] = 0x12
    data[tag + 1:tag + 3] = bytes([0x8e, 0x0e])
    data[end - 2:end] = bytes([0x20, 0x00])
assert len(data) == len(open(src, 'rb').read()), 'the rewrite changed the length of the file'
open(dst, 'wb').write(bytes(data))
EOF
done

for variant in packed unpacked unknown_field
do
    ORC_FILE="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_$variant.orc"
    $CLICKHOUSE_LOCAL -q "
        SELECT '$variant',
            (SELECT count() FROM file('$ORC_FILE') WHERE f = 1.0),
            (SELECT count() FROM file('$ORC_FILE') WHERE f = 5.0)
        SETTINGS input_format_orc_filter_push_down = 1"
done

$CLICKHOUSE_LOCAL -q "
    SELECT count() FROM file('$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_malformed.orc') WHERE f = 1.0
    SETTINGS input_format_orc_filter_push_down = 1" 2>&1 | grep -o -m1 INCORRECT_DATA

rm "$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}"_*.orc
