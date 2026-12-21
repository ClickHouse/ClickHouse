#!/usr/bin/env bash
# A stateless test may begin with a header of test tags:
#   -- Tags: x, y
#   -- Tag x: why x
# The client removes that header from the statement text before it runs the script
# (the length is computed by getTestTagsLength, documented in src/Client/TestTags.h,
# and used in ClientBase::executeMultiQuery). With --echo the header is therefore
# not echoed, while a leading comment that is not a tag header stays in the text
# and is echoed. Each --queries-file is a separate multi-statement text, so one
# process checks several headers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# 1, 2: the header is recognised although a tab stands before the comment sign or
#   between the comment sign and the tag list, so only the statement is echoed.
# 3 to 6: the text is a header and nothing else, so it runs no statement; it ends
#   right after the comment sign (3), after the comment sign and spaces (4), after
#   the tag list without an end-of-line (5), and with the end-of-line as its last
#   character (6). The file after each of them must still run, which is what
#   `SELECT 3;` to `SELECT 6;` show.
# 7, 8: a two-character end-of-line is skipped as one: CR LF and LF CR.
# 9, 10: a first line without the `Tags:` prefix is no header: the comment stays in
#   the text and is echoed, also when a later line would look like a tag list.
$CLICKHOUSE_LOCAL --echo \
    --queries-file <(printf '%b' '\t-- Tags: a\nSELECT 1;') \
    --queries-file <(printf '%b' '--\tTags: a\nSELECT 2;') \
    --queries-file <(printf '%b' '--') \
    --queries-file <(printf '%b' 'SELECT 3;') \
    --queries-file <(printf '%b' '--   ') \
    --queries-file <(printf '%b' 'SELECT 4;') \
    --queries-file <(printf '%b' '-- Tags: a') \
    --queries-file <(printf '%b' 'SELECT 5;') \
    --queries-file <(printf '%b' '-- Tags: a\n') \
    --queries-file <(printf '%b' 'SELECT 6;') \
    --queries-file <(printf '%b' '-- Tags: a\r\nSELECT 7;') \
    --queries-file <(printf '%b' '-- Tags: a\n\rSELECT 8;') \
    --queries-file <(printf '%b' '-- Note: a\nSELECT 9;') \
    --queries-file <(printf '%b' '-- a comment\n-- Tags: a\nSELECT 10;')
