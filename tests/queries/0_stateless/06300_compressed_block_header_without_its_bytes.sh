#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A compressed block declares its sizes in its header, before any of its bytes: 16 bytes of checksum, the method
# byte, the compressed size including the 9 bytes of the header, then the uncompressed size, little endian. The
# reader grows its buffer as the bytes of a large block arrive, so a header whose bytes never come does not make it
# allocate the declared size. A Keeper session reads its requests through the same reader, from any client.
#
# The body is a whole `NONE` block of 1999 bytes, which holds one `RowBinary` row, then only the header of a second
# block that declares 200 MiB. The first block is longer than `max_query_size`, so the parser of the query stops in
# it, and the `INSERT` reads the second header under its `max_memory_usage` of 100 MB. A reader that allocates the
# declared size fails with MEMORY_LIMIT_EXCEEDED, and one that grows its buffer reaches the end of the body and
# fails with CANNOT_READ_ALL_DATA. Checksums are off, so the blocks carry zeros instead.

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (s String) ENGINE = Memory"

CHECKSUM=$(printf '\\x00%.0s' {1..16})
ROW="\xcd\x0f$(printf 'x%.0s' {1..1997})"
BODY="${CHECKSUM}\x02\xd8\x07\x00\x00\xcf\x07\x00\x00${ROW}${CHECKSUM}\x02\x09\x00\x80\x0c\x00\x00\x80\x0c"
SETTINGS="decompress=1&http_native_compression_disable_checksumming_on_decompress=1&max_query_size=1000&max_memory_usage=100000000"
URL="${CLICKHOUSE_URL}&${SETTINGS}&query=INSERT+INTO+t+FORMAT+RowBinary"
echo -ne "$BODY" | ${CLICKHOUSE_CURL} -sS "$URL" --data-binary @- 2>&1 | grep -m1 -oF -e 'CANNOT_READ_ALL_DATA' -e 'MEMORY_LIMIT_EXCEEDED'

${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t"

# A block larger than what the reader allocates at once still reads whole while its buffer grows: blocks of 8 MiB
# of data that does not compress, with checksums, for a codec that compresses and for `NONE`.
DATA="SELECT s FROM generateRandom('s String', 42, 1000) LIMIT 20000"
EXPECTED=$(${CLICKHOUSE_LOCAL} -q "SELECT count(), sum(cityHash64(s)) FROM ($DATA)")
for codec in LZ4 NONE; do
    ${CLICKHOUSE_CLIENT} -q "TRUNCATE TABLE t"
    ${CLICKHOUSE_LOCAL} -q "$DATA FORMAT RowBinary" | ${CLICKHOUSE_COMPRESSOR} --codec "$codec" --block-size 8388608 \
        | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&decompress=1&query=INSERT+INTO+t+FORMAT+RowBinary" --data-binary @-
    ACTUAL=$(${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(cityHash64(s)) FROM t")
    if [ "$ACTUAL" == "$EXPECTED" ]; then echo "$codec ok"; else echo "$codec: $ACTUAL, expected $EXPECTED"; fi
done
