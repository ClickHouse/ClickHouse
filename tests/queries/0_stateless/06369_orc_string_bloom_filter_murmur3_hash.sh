#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest.

# The row group index of an ORC file may carry a bloom filter per column. For a string column that
# filter holds the Murmur3 hashes of the UTF-8 bytes of the values, in the BLOOM_FILTER_UTF8 stream,
# as the `Bloom Filters` section of the ORC v1 specification describes
# (https://orc.apache.org/specification/ORCv1/). The hash is the 64-bit variant of Murmur3 seeded
# with 104729, as in `org.apache.orc.util.Murmur3` of the reference implementation, and
# `murmur3Hash64` (src/Processors/Formats/Impl/ORC/SearchArgument.cpp) reproduces it: it consumes the
# bytes in 8-byte blocks and folds the remaining 0 to 7 bytes in a separate tail step.
#
# `BloomFilter::testBytes` hashes the *literal of the predicate*, not the stored data, and a row
# group whose filter does not hold that hash is skipped whole. So a hash that disagrees with the
# writer's by a single bit silently drops the rows of the group that holds the match: the query
# returns fewer rows than it must, with no error. This test pins the opposite - with the push-down
# on, every probe below returns the same rows as with the push-down off.
#
# The probed literals are 3, 8, 12, 10, 14 and 13 bytes long, so between them they drive the block
# loop alone (8 bytes, nothing left for the tail), the tail alone (3 bytes, no whole block) and both.
#
# The ClickHouse ORC writer cannot write bloom filters (src/Processors/Formats/Impl/ORC/Writer.h has
# no option for them), and no committed fixture offers one over a string column: of the
# `*bloom_filter*` files under data_orc, three hold a Float64 or a DateTime64 column, which
# `checkInBloomFilter` routes to `testDouble`/`testLong` instead of `testBytes`, and the filter of the
# two `bad_bloom_filter_*.orc`, which do have a string column, is rejected by
# `Reader::hasBadBloomFilters` for the version of its writer and is never loaded. So the file is
# embedded here, as in 06235_parquet_legacy_converted_int_hash_filter.sh.
# PyArrow wrote it, uncompressed, with a row index stride of 4, a bloom filter on `s`, and 8 rows in
# two row groups:
#     s = aaa, kangaroo, kangarooking, zzz        i = 1, 2, 3, 4
#     s = aaa, penguinpen, penguinpenguin, zzz    i = 5, 6, 7, 8
# Its software version is 2.2.2, which is not one of the releases whose bloom filters
# `Reader::hasBadBloomFilters` rejects, so the filters are loaded. Both groups hold `aaa` and `zzz`,
# so the two groups have the same minimum and the same maximum and no probe below can be skipped by
# the statistics of a group - the bloom filter is the only thing that can skip one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE=$CLICKHOUSE_TMP/orc_string_bloom_$CLICKHOUSE_TEST_UNIQUE_NAME.orc

base64 -d <<'EOF' | gunzip > "$DATA_FILE"
H4sIAAAAAAACA22Pv0oDQRDGZ/+4N2yuWFbR9VAIVx0WcohIOCzUgAZEEoMvcIKEIFyCYpMqWIql
hYW+hJ2FIFr6GJa2NnbO7UkkKFv8ZubbmW+m3W1qZSXKDky4qAUAWIsyDrXI89yK0Wjk1ispAvlH
2iQpxFqEd18fTy/7N/NVdv34dvuwvTyrreY0MERpFXKDbo7+lzX5U9PGlON3g8Zr9k5TT/Oil58N
BhP2ix75kDI8KXoX/YLwG5Ug9TngXCtUBpzxZG6DiMQln3OX6NKfOUVkxIYnd5IuBwN+O3CMMmIk
9g6OdKIlYrku4tTJQ38y+hbjWh1AYe55VCNcMbdTP0wwthhaznjEziPWr0MCKcSIwSSSVZRi5j2y
fzyyKY8t2WLHM2ur9HBAm47HMuYQJiupuvwUot1tLnwDcdWk2NEBAAA=
EOF

# `aaa` is in both groups, `kangaroo` and `kangarooking` only in the first, `penguinpen` and
# `penguinpenguin` only in the second, `kangarooqueen` in neither. The number of matching rows and
# the smallest `i` among them must not depend on the push-down.
QUERIES=""
for value in aaa kangaroo kangarooking penguinpen penguinpenguin kangarooqueen
do
    for push_down in 0 1
    do
        QUERIES+="SELECT '$value', $push_down, count(), min(i) FROM file('$DATA_FILE', ORC)
                  WHERE s = '$value' SETTINGS input_format_orc_filter_push_down = $push_down;"
    done
done
$CLICKHOUSE_LOCAL -q "$QUERIES"

rm "$DATA_FILE"
