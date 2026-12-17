#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the `DWARF` format is not built in the fast test.
# Tag no-msan: the `DWARF` format is not built with MSan.

# The inputs of one asynchronous insert flush are parsed by one `DWARF` format, and each input must be parsed
# as if it were the only one: an input without `.debug_addr` is rejected even after an input that has it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

prefix="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Copies of `tiny_dwarf5` with `.debug_rnglists` or `.debug_addr` renamed away.
python3 - "$CUR_DIR/data_dwarf/tiny_dwarf5" "$prefix" <<'PY'
import sys
data = open(sys.argv[1], 'rb').read()
for section, suffix in [(b'.debug_rnglists', '_no_rnglists'), (b'.debug_addr', '_no_addr')]:
    assert data.count(section + b'\0') == 1
    open(sys.argv[2] + suffix, 'wb').write(data.replace(section + b'\0', b'.debug_' + b'x' * (len(section) - 7) + b'\0'))
PY

$CLICKHOUSE_CLIENT -q "CREATE TABLE dwarf_async (offset UInt64, ranges Array(Tuple(UInt64, UInt64))) ENGINE = MergeTree ORDER BY offset"

# The busy timeout is long enough for the queue to be flushed only explicitly, once all inputs are queued.
url="${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=1&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000&query=INSERT+INTO+dwarf_async+FORMAT+DWARF"

function insert_queued()
{
    ${CLICKHOUSE_CURL} -sS "$url" --data-binary "@$1" > "$2" 2>&1 &
    while [[ $($CLICKHOUSE_CLIENT -q "SELECT sum(length(entries.query_id)) FROM system.asynchronous_inserts WHERE database = currentDatabase() AND table = 'dwarf_async'") -lt $3 ]]
    do
        sleep 0.1
    done
}

# The first input fails with all other sections found, the second one lacks the section the first one had,
# the third one is valid.
insert_queued "${prefix}_no_rnglists" "${prefix}_1.out" 1
insert_queued "${prefix}_no_addr" "${prefix}_2.out" 2
insert_queued "$CUR_DIR/data_dwarf/tiny_dwarf5" "${prefix}_3.out" 3
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE dwarf_async"
wait

grep -o -m1 'Missing .debug_rnglists section' "${prefix}_1.out"
grep -o -m1 'Missing .debug_addr section' "${prefix}_2.out"
cat "${prefix}_3.out"
$CLICKHOUSE_CLIENT -q "SELECT count(), countIf(notEmpty(ranges)) FROM dwarf_async"

$CLICKHOUSE_CLIENT -q "DROP TABLE dwarf_async"
rm -f "${prefix}"_*
