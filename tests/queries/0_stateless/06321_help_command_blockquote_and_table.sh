#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `help <name>` command renders the Markdown `description` of `system.documentation` for the
# terminal (src/Client/TerminalMarkdownRenderer.h). This test covers where two of the recognized
# block constructs begin and end:
#   - a blockquote is rendered as a quote: every quoted source line becomes one output line in which
#     the `>` marker is replaced by the quote prefix, the line is not re-wrapped, and the inline
#     constructs inside it (here inline code) are rendered as in any other text;
#   - a table is recognized also where its header row follows a line of prose directly, without a
#     blank line in between, so that the header row is not swallowed by the paragraph.
#
# The output of `clickhouse-local -q` is a (non-tty) pipe, so the rendering is deterministic plain
# text. Both constructs are compared against the documentation source instead of against a fixed
# phrase, so the test does not depend on the wording of the documentation.

quote_prefix='│ '
# A separator row of a Markdown table (`|---|---|`) and a row of the frame of a rendered table.
md_table_separator='^[[:space:]]*\|[-:| ]+\|[[:space:]]*$'
rendered_table_border='^\+[-+]+\+$'

description() {
    $CLICKHOUSE_LOCAL -q "SELECT description FROM system.documentation WHERE lower(name) = lower('$1') FORMAT TSVRaw"
}

same() { if [ "$1" = "$2" ]; then echo 1; else echo 0; fi; }
positive() { if [ "$1" -gt 0 ]; then echo 1; else echo 0; fi; }

# A blockquote: the documentation of `EXCEPT` opens with a one-line quote whose only inline markup
# is inline code around the keyword.
src=$(description EXCEPT | sed -n 's/^> \?//p')
out=$($CLICKHOUSE_LOCAL -q "help EXCEPT")
rendered=$(printf '%s\n' "$out" | sed -n "s/^$quote_prefix//p")

# Without a blockquote in the documentation the checks below would be vacuous.
echo "EXCEPT: the documentation has a blockquote: $(positive "$(printf '%s\n' "$src" | grep -c .)")"
# One rendered line per quoted source line: the quote is neither re-wrapped nor merged.
echo "EXCEPT: one rendered line per quoted source line: $(same "$(printf '%s\n' "$src" | wc -l)" "$(printf '%s\n' "$rendered" | wc -l)")"
# No `>` marker survives: the line is rendered as a quote instead of being passed through as text.
echo "EXCEPT: rendered lines that still start with the marker: $(printf '%s\n' "$out" | grep -c '^>')"
# The quoted text itself is rendered verbatim, with its inline markup resolved: removing the
# backticks of the inline code from the source has to give exactly the rendered line.
echo "EXCEPT: the quoted text is rendered verbatim: $(same "$(printf '%s\n' "$src" | tr -d '`')" "$rendered")"

# A table after a line of prose: in the documentation of `TRUNCATE` every parameter table has a
# literal `<br/>` line (prose, not a component tag) directly above its header row.
src_doc=$(description TRUNCATE)
out=$($CLICKHOUSE_LOCAL -q "help TRUNCATE")
# Separator rows of the source whose header row follows a non-blank line (same pattern as above,
# spelled for awk).
after_prose=$(printf '%s\n' "$src_doc" | awk '
    { l[NR] = $0 }
    END { for (i = 3; i <= NR; i++)
              if (l[i] ~ /^[ \t]*\|[-:| ]+\|[ \t]*$/ && l[i - 1] ~ /\|/ && l[i - 2] ~ /[^ \t]/) n++
          print n + 0 }')
# Each rendered table is framed by three border rows: above the header, below it, and at the end.
borders=$(printf '%s\n' "$out" | grep -cE "$rendered_table_border")

echo "TRUNCATE: tables of the documentation whose header row follows prose: $(positive "$after_prose")"
echo "TRUNCATE: every table of the documentation is rendered as a table: $(same "$(printf '%s\n' "$src_doc" | grep -cE "$md_table_separator")" "$((borders / 3))")"
# A separator row in the output would mean the table was passed through as paragraph text.
echo "TRUNCATE: separator rows that are passed through as text: $(printf '%s\n' "$out" | grep -cE "$md_table_separator")"
