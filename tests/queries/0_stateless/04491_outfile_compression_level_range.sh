#!/usr/bin/env bash
# Tags: no-fasttest
# `INTO OUTFILE ... COMPRESSION 'gzip'/'deflate' LEVEL N` validates N against `getCompressionLevelRange`.
# gzip/zlib accept compression levels up to 12. The SQL `LEVEL` form must stay in line with the writer
# (and with the `output_format_compression_level` / `http_zlib_compression_level` paths).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -o pipefail

max_level=12
over_level=$((max_level + 1))

query="SELECT number, toString(number % 100) FROM numbers(100000)"
reference=$(${CLICKHOUSE_LOCAL} -q "$query FORMAT TSV" | md5sum)

echo "== gzip: low levels and the build's max level round-trip via external gunzip =="
for level in 1 9 "$max_level"; do
    out="${CLICKHOUSE_TMP}/04491_out_${level}.gz"
    rm -f "$out"
    ${CLICKHOUSE_LOCAL} -q "$query INTO OUTFILE '$out' COMPRESSION 'gzip' LEVEL ${level} FORMAT TSV" >/dev/null
    got=$(gunzip -c "$out" | md5sum)
    [ "$got" = "$reference" ] && echo "level <= max: OK" || echo "level <= max: MISMATCH"
    rm -f "$out"
done

echo "== gzip: above-max level rejected before writing =="
out="${CLICKHOUSE_TMP}/04491_out_over.gz"
rm -f "$out"
${CLICKHOUSE_LOCAL} -q "$query INTO OUTFILE '$out' COMPRESSION 'gzip' LEVEL ${over_level} FORMAT TSV" 2>&1 | grep -o -m1 "Invalid compression level"
[ -e "$out" ] && echo "file written: UNEXPECTED" || echo "file not written: OK"
rm -f "$out"

echo "== deflate (zlib): max level accepted, output round-trips via ClickHouse =="
out="${CLICKHOUSE_TMP}/04491_out.deflate"
rm -f "$out"
${CLICKHOUSE_LOCAL} -q "$query INTO OUTFILE '$out' COMPRESSION 'deflate' LEVEL ${max_level} FORMAT TSV" >/dev/null
# ORDER BY a: reading back through file() does not preserve row order under input_format_parallel_parsing.
got=$(${CLICKHOUSE_LOCAL} -q "SELECT * FROM file('$out', 'TSV', 'a UInt64, b String', 'deflate') ORDER BY a FORMAT TSV" | md5sum)
[ "$got" = "$reference" ] && echo "deflate max level: OK" || echo "deflate max level: MISMATCH"
rm -f "$out"

echo "== deflate (zlib): above-max level rejected =="
out="${CLICKHOUSE_TMP}/04491_out2.deflate"
rm -f "$out"
${CLICKHOUSE_LOCAL} -q "$query INTO OUTFILE '$out' COMPRESSION 'deflate' LEVEL ${over_level} FORMAT TSV" 2>&1 | grep -o -m1 "Invalid compression level"
rm -f "$out"
