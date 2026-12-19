#!/usr/bin/env bash
# shellcheck disable=SC2015

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Check for a build without debug symbols: DISABLE_ALL_DEBUG_SYMBOLS gives `-g0` to the compiler,
# while the `Release` build type and STRIP_DEBUG_SYMBOLS_AT_LINK make the linker strip them.
if [ $($CLICKHOUSE_LOCAL -q "SELECT countIf((name = 'CXX_FLAGS' AND value LIKE '%-g0%') OR (name = 'LINK_FLAGS' AND value LIKE '%--strip-debug%')) > 0 FROM system.build_options") -eq 1 ]; then
    echo "@@SKIP@@: No debug symbols"
    exit 0
fi
# MacOS does not have file:line (backtrace_symbols() does not provide this info)
if [ $($CLICKHOUSE_LOCAL -q "SELECT value = 'Darwin' FROM system.build_options WHERE name = 'SYSTEM'") -eq 1 ]; then
    echo "@@SKIP@@: MacOS does not have file:line in stacktraces"
    exit 0
fi

# NOTE: that this test uses stacktrace instead of addressToLineWithInlines() or
# similar, since that code (use / might use) different code path in Dwarf
# parser.
#
# Also note, that to rely on this test one should assume that CI packages uses
# ThinLTO builds.
#
# Due to inlining, it can show vector instead of Exception.cpp

$CLICKHOUSE_LOCAL --stacktrace -q 'select throwIf(1)' |& grep -q -P '(Common/Exception.cpp|libcxx/include/vector):[0-9]+:[0-9]+: DB::Exception::Exception' && echo 1 || $CLICKHOUSE_LOCAL --stacktrace -q 'select throwIf(1)'
