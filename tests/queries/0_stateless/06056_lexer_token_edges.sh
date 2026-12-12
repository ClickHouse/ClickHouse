#!/usr/bin/env bash
# Token edges of the SQL lexer: the whitespace set, an underscore inside the integer that follows a
# tuple-access dot, digit-led words that are not numeric literals, and tokens that end exactly at the
# end of the query text (no trailing semicolon, so the buffer ends inside the last token).
# Expected behaviour: docs/reference/syntax.mdx - "Spaces" (space symbols separate syntactical
# constructions), "Identifiers" (an identifier may begin with a digit only if it is not a numeric
# literal, and such an identifier cannot contain `$`; `1a$b` is listed as an invalid identifier) and
# "Numeric literals" (underscores inside a numeric literal are ignored, so 1_1 is 11).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints only the name of the error code, never the text of the exception.
code() { grep -oaF SYNTAX_ERROR || echo NO_SYNTAX_ERROR; }

# A vertical tab separates tokens exactly like a space; without it the words would run together.
echo -n 'vtab_separates_tokens '
$CLICKHOUSE_CLIENT -q $'SELECT\v100\v+\v11\vAS\vs'

# After a tuple-access dot only a plain integer is read, and `_` in it is ignored: .1_1 is element 11.
echo -n 'underscore_in_tuple_index '
$CLICKHOUSE_CLIENT -q 'SELECT (100,101,102,103,104,105,106,107,108,109,110).1_1'

# A digit-led word that holds a dot is neither a numeric literal nor an identifier.
echo -n 'dot_inside_digit_led_word '
$CLICKHOUSE_CLIENT -q 'SELECT 1.2a' 2>&1 | code

# A digit-led identifier cannot contain `$`, so the word ends before it and `$b` is left over.
echo -n 'dollar_in_digit_led_word '
$CLICKHOUSE_CLIENT -q 'SELECT 1 AS 1a$b' 2>&1 | code

# The exponent of a dot-led number has no sign and its only digit is the last character of the query.
echo -n 'exponent_last_character '
$CLICKHOUSE_LOCAL -q 'SELECT 1+.1e5'

# The regular-expression operator `!~` is complete at the end of the query, but has no right operand.
echo -n 'not_tilde_at_end '
$CLICKHOUSE_LOCAL -q 'SELECT 1 !~' 2>&1 | code

# A single `@` at the end of the query is not the start of `@@`.
echo -n 'single_at_at_end '
$CLICKHOUSE_LOCAL -q 'SELECT @' 2>&1 | code

# A lone 0xE2 byte at the end of the query is too short to be the UTF-8 minus sign or a unicode quote.
echo -n 'truncated_utf8_at_end '
$CLICKHOUSE_LOCAL -q $'SELECT \xe2' 2>&1 | code

# U+2211 starts with 0xE2 like the UTF-8 minus sign U+2212, but is not an operator.
echo -n 'e2_is_not_the_minus_sign '
$CLICKHOUSE_LOCAL -q $'SELECT \xe2\x88\x91' 2>&1 | code
