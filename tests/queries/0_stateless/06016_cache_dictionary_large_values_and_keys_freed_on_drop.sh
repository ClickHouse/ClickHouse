#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `cache` and `complex_key_cache` dictionary keeps its String values and complex keys in an arena, which serves values
# above 64 KiB from the allocator directly. Dropping the dictionary must free them. A leak reports only at process exit,
# so the queries run in a short-lived `clickhouse-local` with its own sanitizer log, and the leak reports in it are
# counted: 0 on every build. The pipeline keeps the shell from printing a job status line.
dir="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "${dir:?}"
mkdir -p "$dir"
trap 'rm -rf "${dir:?}"' EXIT

log="$dir/sanitizer"
o="log_path=$log"
ASAN_OPTIONS="${ASAN_OPTIONS:+$ASAN_OPTIONS:}$o" MSAN_OPTIONS="${MSAN_OPTIONS:+$MSAN_OPTIONS:}$o" \
TSAN_OPTIONS="${TSAN_OPTIONS:+$TSAN_OPTIONS:}$o" UBSAN_OPTIONS="${UBSAN_OPTIONS:+$UBSAN_OPTIONS:}$o" \
    $CLICKHOUSE_LOCAL --query "
        CREATE TABLE src (id UInt64, v String) ENGINE = Memory;
        INSERT INTO src SELECT number, repeat('v', 70000) FROM numbers(40);
        CREATE TABLE src_complex (k String, v String) ENGINE = Memory;
        INSERT INTO src_complex SELECT repeat('k', 70000), 'found';

        -- 40 keys in 16 cells: later keys replace earlier values, so the dictionary also frees values above 64 KiB itself.
        CREATE DICTIONARY d (id UInt64, v String DEFAULT '') PRIMARY KEY id
        SOURCE(CLICKHOUSE(TABLE 'src')) LIFETIME(MIN 1000 MAX 1000) LAYOUT(CACHE(SIZE_IN_CELLS 16));
        CREATE DICTIONARY d_complex (k String, v String DEFAULT 'missing') PRIMARY KEY k
        SOURCE(CLICKHOUSE(TABLE 'src_complex')) LIFETIME(MIN 1000 MAX 1000) LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 16));

        SELECT sum(length(dictGet('d', 'v', number))) FROM numbers(40);
        SELECT dictGet('d_complex', 'v', tuple(repeat('k', 70000)));
        SELECT dictGet('d_complex', 'v', tuple(repeat('m', 70000)));

        DROP DICTIONARY d;
        DROP DICTIONARY d_complex;
        SELECT 'dropped';
    " | cat
echo "leaks: $(cat "$log"* 2>/dev/null | grep -c 'detected memory leaks')"
