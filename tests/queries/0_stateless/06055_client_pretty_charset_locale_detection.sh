#!/usr/bin/env bash
# Tags: no-darwin
# Tag no-darwin: the test needs "script -qc" to give the client a pty, which darwin does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When a result goes to a terminal whose locale does not announce UTF-8, the client prints the
# Pretty formats with the ASCII grid instead of the Unicode box-drawing one, so that the box
# characters cannot corrupt such a terminal: "If the result is written to a terminal that does not
# support UTF-8 (e.g. with LANG=C), fall back to ASCII for the Pretty formats. [...] Respect an
# explicit choice of the charset by the user" (src/Client/ClientBase.cpp), which is the behaviour
# asked for in https://github.com/ClickHouse/ClickHouse/issues/12414 and the documented automatic
# value of the setting output_format_pretty_grid_charset.
#
# The choice comes from terminalSupportsUTF8 (src/Common/TerminalSize.cpp): it reads the locale
# environment variables in the order of precedence LC_ALL, LC_CTYPE, LANG, keeps the first one that
# is set and not empty, and answers true when that value contains the three letters "utf" in any
# case. This test checks that answer through its only user-visible effect, the grid of a
# PrettyCompact result.
#
# The locale is read only when the stdout of the client is a terminal, so every run goes through
# "script -qc", which allocates a pty and copies what is written to it into a file (the pattern of
# 04625_client_chime_config). The locale environment is replaced per run, and
# output_format_pretty_grid_charset is never set: an explicit choice of the user would turn the
# locale detection off.

tty_out="${CLICKHOUSE_TMP}/06055_tty_${CLICKHOUSE_DATABASE}.txt"
trap 'rm -f "${tty_out}"' EXIT

# The data row of the one-column PrettyCompact result, with the cell separator of each mode:
# U+2502 BOX DRAWINGS LIGHT VERTICAL in UTF-8 mode, a plain "|" in ASCII mode. Both tokens carry
# the decoded value of the row, so every case needs a rendered result to be decided at all: a run
# whose query fails, or that prints no result, matches neither token and reports "NO RESULT"
# instead of being counted as ASCII.
utf8_row=$'\xe2\x94\x82 ab  \xe2\x94\x82'
ascii_row='| ab  |'

grid_charset() {
    # Run one query on a pty with LC_ALL, LC_CTYPE and LANG removed and the given assignments
    # applied instead, and print the grid charset that the client chose for the result.
    /usr/bin/script -qc "env -u LC_ALL -u LC_CTYPE -u LANG $1 ${CLICKHOUSE_CLIENT} --progress off --output_format_pretty_color 0 -q \"SELECT 'ab' AS col FORMAT PrettyCompact\"" /dev/null > "${tty_out}" 2>&1
    if grep -qF -- "${utf8_row}" "${tty_out}"; then
        echo "UTF-8"
    elif grep -qF -- "${ascii_row}" "${tty_out}"; then
        echo "ASCII"
    else
        echo "NO RESULT"
    fi
}

# 1. The variable of the highest precedence is set to the empty string and the two others are
#    unset, so no locale is named at all: the "C" locale is in effect, which is not UTF-8.
echo "1. LC_ALL empty, LC_CTYPE and LANG unset: $(grid_charset 'LC_ALL=')"
# 2. A lower-case UTF-8 locale name: the three letters are compared without regard to case.
echo "2. LC_ALL=c.utf8: $(grid_charset 'LC_ALL=c.utf8')"
# 3. "ut" without the "f": all three letters are needed, so this name is not the name of a UTF-8
#    locale - and an unknown locale name leaves the "C" locale in effect, which is not one either.
echo "3. LC_ALL=C.ut8: $(grid_charset 'LC_ALL=C.ut8')"
# 4. LANG is the last of the three variables and is read when both variables before it are unset.
echo "4. LANG=c.utf8, LC_ALL and LC_CTYPE unset: $(grid_charset 'LANG=c.utf8')"
