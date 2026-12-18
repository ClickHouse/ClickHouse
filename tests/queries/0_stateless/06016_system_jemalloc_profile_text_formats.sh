#!/usr/bin/env bash
# Tags: no-tsan, no-asan, no-msan, no-ubsan, no-fasttest, no-debug
# Tag no-tsan: jemalloc, and with it the heap profiler, is not built under sanitizers
# Tag no-asan: jemalloc, and with it the heap profiler, is not built under sanitizers
# Tag no-msan: jemalloc, and with it the heap profiler, is not built under sanitizers
# Tag no-ubsan: jemalloc, and with it the heap profiler, is not built under sanitizers
# Tag no-fasttest: the fast-test build has ENABLE_LIBRARIES=0, so it has no jemalloc
# Tag no-debug: symbolizing a heap profile is too slow against the DWARF of the debug build
#               (every existing system.jemalloc_profile_text test carries this tag)

# `system.jemalloc_profile_text` renders the last jemalloc heap profile in the rendering chosen by
# `jemalloc_profile_text_output_format` (`raw`, `symbolized` or `collapsed`);
# `jemalloc_profile_text_symbolize_with_inline` adds the inline frames of an address to the symbolization and
# `jemalloc_profile_text_collapsed_use_count` weights the `collapsed` stacks by the number of live allocations
# instead of by live bytes. All three settings are documented in
# docs/reference/settings/session-settings/jemalloc-profile.mdx and in
# docs/concepts/features/performance/allocation-profiling.mdx. Reading the table needs the
# `SYSTEM JEMALLOC` privilege (docs/reference/sql-reference/statements/grant.mdx).
# The renderings that resolve names are queried with `allow_introspection_functions = 1` only: they resolve
# them without it too - a known bypass, tracked in https://github.com/ClickHouse/ClickHouse/issues/136061.
# Inline symbolization is pinned off everywhere: the server runs with `jemalloc_enable_global_profiler`, whose
# profile holds thousands of distinct addresses and resolving all their inline frames takes tens of seconds
# (03925_jemalloc_profile_system_table.sh pins it off for the same reason).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_jemalloc_profile_text_${CLICKHOUSE_DATABASE}"

# One live, sampled 100 MB allocation: it keeps the profiles below non-empty and gives the bytes-weighted
# `collapsed` rendering a stack of at least 100 MB.
$CLICKHOUSE_CLIENT --query "
DROP TABLE IF EXISTS t_jemalloc_profile_text;
CREATE TABLE t_jemalloc_profile_text (s String) ENGINE = Memory;
INSERT INTO t_jemalloc_profile_text
SELECT repeat(repeat('a', 100), 1000000)
SETTINGS jemalloc_enable_profiler = 1;
"

# `raw` is the jemalloc heap profile text itself: the `heap_v2/<sampling interval>` header, `@ <addresses>`
# stack lines and `<thread>: <live count>: <live bytes> [<total count>: <total bytes>]` records. It resolves
# no address to a name, so introspection stays disabled here.
$CLICKHOUSE_CLIENT --query "
SELECT
    'raw',
    countIf(match(line, '^heap_v2/[0-9]+\$')),
    countIf(startsWith(line, '@ 0x')) > 0,
    countIf(match(line, '^ *t[0-9*]+: [0-9]+: [0-9]+ \\[[0-9]+: [0-9]+\\]')) > 0
FROM system.jemalloc_profile_text
SETTINGS
    allow_introspection_functions = 0,
    jemalloc_profile_text_output_format = 'raw',
    jemalloc_profile_text_symbolize_with_inline = 0,
    jemalloc_profile_text_collapsed_use_count = 0;
"

# `symbolized` is what `jeprof` expects: a `--- symbol` section that maps every address of the profile to a
# name, then the same heap profile behind a `--- heap` header.
$CLICKHOUSE_CLIENT --query "
SELECT
    'symbolized',
    countIf(line = '--- symbol'),
    countIf(line = '--- heap'),
    countIf(match(line, '^heap_v2/[0-9]+\$')),
    countIf(match(line, '^0x[0-9a-f]+ [^ ]')) > 0
FROM system.jemalloc_profile_text
SETTINGS
    allow_introspection_functions = 1,
    jemalloc_profile_text_output_format = 'symbolized',
    jemalloc_profile_text_symbolize_with_inline = 0,
    jemalloc_profile_text_collapsed_use_count = 0;
"

# `collapsed` is the FlameGraph input format: one `frame;frame;... <weight>` line per stack, every weight
# positive. The weight is live bytes by default, so the 100 MB string above makes one stack weigh 100 MB or
# more. With `jemalloc_profile_text_collapsed_use_count` the weights count live allocations instead of bytes,
# so no stack reaches the byte count of that one string.
for use_count in 0 1
do
    $CLICKHOUSE_CLIENT --query "
    SELECT 'collapsed', $use_count, count() > 0, countIf(weight > 0) = count(), max(weight) >= 100000000
    FROM
    (
        SELECT toUInt64OrZero(extract(line, ' ([0-9]+)\$')) AS weight
        FROM system.jemalloc_profile_text
        SETTINGS
            allow_introspection_functions = 1,
            jemalloc_profile_text_output_format = 'collapsed',
            jemalloc_profile_text_symbolize_with_inline = 0,
            jemalloc_profile_text_collapsed_use_count = $use_count
    );
    "
done

# Without the `SYSTEM JEMALLOC` privilege the table refuses to render a profile, for the symbolizing
# renderings too: no stack, no address and no resolved name reaches a user who may read the table but was
# not granted the profiler.
$CLICKHOUSE_CLIENT --query "
DROP USER IF EXISTS $user;
CREATE USER $user IDENTIFIED WITH PLAINTEXT_PASSWORD BY 'hello';
GRANT SELECT ON system.jemalloc_profile_text TO $user;
"

for format in raw symbolized collapsed
do
    echo -n "denied $format "
    $CLICKHOUSE_CLIENT --user "$user" --password hello --query "
    SELECT count()
    FROM system.jemalloc_profile_text
    SETTINGS
        allow_introspection_functions = 1,
        jemalloc_profile_text_output_format = '$format',
        jemalloc_profile_text_symbolize_with_inline = 0,
        jemalloc_profile_text_collapsed_use_count = 0
    " 2>&1 | grep -o 'ACCESS_DENIED' | head -1
done

$CLICKHOUSE_CLIENT --query "DROP USER $user; DROP TABLE t_jemalloc_profile_text;"
