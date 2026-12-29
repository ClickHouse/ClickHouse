#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The row numbers are to the left of the table, with a dot: the expected bytes below start with that gutter.
GUTTER="--output_format_pretty_row_numbers_inside_table=0 --output_format_pretty_dots_after_row_numbers=1"

# Pick the first output line that starts with the literal `1. ` (the row-numbered
# data line for the first row), then return the line bytes as a single hex string.
# Avoids loose `grep` matches against intermediate borders.
data_line_hex()
{
    LC_ALL=C awk 'substr($0, 1, 3) == "1. " { printf "%s", $0; exit }' \
        | od -An -v -tx1 \
        | tr -d ' \n'
}

# Header and footer name rows in the `Pretty` (full) style are the only lines
# that contain the bold bar `┃`; borders use `┏`/`┡`/`━` and data rows use `│`.
first_bold_bar_line_hex()
{
    LC_ALL=C awk -v bar="$(printf '\342\224\203')" 'index($0, bar) { printf "%s", $0; exit }' \
        | od -An -v -tx1 \
        | tr -d ' \n'
}

last_bold_bar_line_hex()
{
    LC_ALL=C awk -v bar="$(printf '\342\224\203')" 'index($0, bar) { line = $0 } END { printf "%s", line }' \
        | od -An -v -tx1 \
        | tr -d ' \n'
}

run_pretty()
{
    local format=$1
    shift
    $CLICKHOUSE_CLIENT --output_format_pretty_color=0 $GUTTER "$@" \
        --query="SELECT toUInt64(7) AS number, 'x' AS label FORMAT ${format}"
}

# Expected byte building blocks.
N=c2a0           # `U+00A0` NO-BREAK SPACE in UTF-8
S=20             # ASCII space
BAR=e29482       # `│` U+2502
BOLD_BAR=e29483  # `┃` U+2503
ROW_MARKER=312e20  # `1. `

# `PrettyCompact` data row, NBSP setting on:
#   1. │<1N leading><5N pad>7<1N trailing>│<1N leading>x<4N pad><1N trailing>│
expected_pc_nbsp="${ROW_MARKER}${BAR}${N}${N}${N}${N}${N}${N}37${N}${BAR}${N}78${N}${N}${N}${N}${N}${BAR}"
actual_pc_nbsp=$(run_pretty PrettyCompact --output_format_pretty_use_nbsp_for_padding=1 | data_line_hex)

# `PrettyCompact` data row, default: same shape, every space is `0x20`.
expected_pc_default="${ROW_MARKER}${BAR}${S}${S}${S}${S}${S}${S}37${S}${BAR}${S}78${S}${S}${S}${S}${S}${BAR}"
actual_pc_default=$(run_pretty PrettyCompact | data_line_hex)

# `Pretty` data row uses `│` for cells (the `┃` only appears in the bold header frame).
expected_p_nbsp="${ROW_MARKER}${BAR}${N}${N}${N}${N}${N}${N}37${N}${BAR}${N}78${N}${N}${N}${N}${N}${BAR}"
actual_p_nbsp=$(run_pretty Pretty --output_format_pretty_use_nbsp_for_padding=1 | data_line_hex)

# `PrettySpace` data row, NBSP setting on. No bars; cells join through padding.
#   1. <1N leading><5N pad>7<1N trailing><1N column-separator><1N leading>x<4N pad><1N trailing>
expected_ps_nbsp="${ROW_MARKER}${N}${N}${N}${N}${N}${N}37${N}${N}${N}78${N}${N}${N}${N}${N}"
actual_ps_nbsp=$(run_pretty PrettySpace --output_format_pretty_use_nbsp_for_padding=1 | data_line_hex)

# Row-number left padding: with `numbers(12)` single-digit rows need one leading
# pad before `1.`, `2.`, ..., `9.`. Line 2 of the output is the data row for `1.`;
# its first two bytes should be `U+00A0` when the setting is on.
single_digit_row_lead_hex=$(
    $CLICKHOUSE_CLIENT --output_format_pretty_color=0 $GUTTER \
        --output_format_pretty_use_nbsp_for_padding=1 \
        --query="SELECT number FROM numbers(12) FORMAT PrettyCompact" \
        | sed -n '2p' | head -c 2 | od -An -v -tx1 | tr -d ' \n'
)

# The same table with the row numbers in a cell of their own: the padding of this cell is NBSP too.
#   │<1N leading><1N pad>1<1N trailing>│
expected_cell_nbsp="${BAR}${N}${N}31${N}${BAR}"
actual_cell_nbsp=$(
    $CLICKHOUSE_CLIENT --output_format_pretty_color=0 \
        --output_format_pretty_use_nbsp_for_padding=1 \
        --query="SELECT number FROM numbers(12) FORMAT PrettyCompact" \
        | sed -n '2p' | head -c 13 | od -An -v -tx1 | tr -d ' \n'
)

# `Pretty` header names row, NBSP setting on. The value `1234567890` is wider
# than the name `n`, so the right-aligned name gets 9 padding characters; the
# left-aligned `s` gets 1. The row-number gutter (3 chars for one row) and the
# padding around the bold frame `┃` must be NBSP too.
#   <3N gutter>┃<1N><9N pad>n<1N>┃<1N>s<1N pad><1N>┃
expected_header_nbsp="${N}${N}${N}${BOLD_BAR}${N}${N}${N}${N}${N}${N}${N}${N}${N}${N}6e${N}${BOLD_BAR}${N}73${N}${N}${BOLD_BAR}"
actual_header_nbsp=$(
    $CLICKHOUSE_CLIENT --output_format_pretty_color=0 $GUTTER \
        --output_format_pretty_use_nbsp_for_padding=1 \
        --query="SELECT toUInt64(1234567890) AS n, 'xy' AS s FORMAT Pretty" \
        | first_bold_bar_line_hex
)

# `Pretty` footer names row (forced via `..._min_rows = 1`), NBSP setting on.
# Same shape as the header of that table: values are 10 wide, name `n` gets
# 9 padding characters, gutter is 3 chars for 3 rows.
#   <3N gutter>┃<1N><9N pad>n<1N>┃
expected_footer_nbsp="${N}${N}${N}${BOLD_BAR}${N}${N}${N}${N}${N}${N}${N}${N}${N}${N}6e${N}${BOLD_BAR}"
actual_footer_nbsp=$(
    $CLICKHOUSE_CLIENT --output_format_pretty_color=0 $GUTTER \
        --output_format_pretty_use_nbsp_for_padding=1 \
        --output_format_pretty_display_footer_column_names=1 \
        --output_format_pretty_display_footer_column_names_min_rows=1 \
        --query="SELECT toUInt64(1000000000 + number) AS n FROM numbers(3) FORMAT Pretty" \
        | last_bold_bar_line_hex
)

# `PrettyCompact` under `ASCII` charset, setting on: NBSP must be suppressed.
ascii_charset_hex=$(run_pretty PrettyCompact \
    --output_format_pretty_use_nbsp_for_padding=1 \
    --output_format_pretty_grid_charset=ASCII \
    | data_line_hex)

[[ "$expected_pc_nbsp"     == "$actual_pc_nbsp"     ]] && echo "PrettyCompact NBSP data row matches expected bytes" || echo "PrettyCompact NBSP data row MISMATCH: $actual_pc_nbsp vs $expected_pc_nbsp"
[[ "$expected_pc_default"  == "$actual_pc_default"  ]] && echo "PrettyCompact default data row matches expected bytes" || echo "PrettyCompact default data row MISMATCH: $actual_pc_default vs $expected_pc_default"
[[ "$expected_p_nbsp"      == "$actual_p_nbsp"      ]] && echo "Pretty NBSP data row matches expected bytes"        || echo "Pretty NBSP data row MISMATCH: $actual_p_nbsp vs $expected_p_nbsp"
[[ "$expected_ps_nbsp"     == "$actual_ps_nbsp"     ]] && echo "PrettySpace NBSP data row matches expected bytes"   || echo "PrettySpace NBSP data row MISMATCH: $actual_ps_nbsp vs $expected_ps_nbsp"
[[ "$single_digit_row_lead_hex" == "$N" ]] && echo "Row-number left pad on single-digit row is NBSP" || echo "Row-number left pad MISMATCH: $single_digit_row_lead_hex"
[[ "$expected_cell_nbsp"   == "$actual_cell_nbsp"   ]] && echo "Row-number cell NBSP padding matches expected bytes" || echo "Row-number cell NBSP padding MISMATCH: $actual_cell_nbsp vs $expected_cell_nbsp"
[[ "$expected_header_nbsp"  == "$actual_header_nbsp"  ]] && echo "Pretty NBSP header row matches expected bytes"      || echo "Pretty NBSP header row MISMATCH: $actual_header_nbsp vs $expected_header_nbsp"
[[ "$expected_footer_nbsp"  == "$actual_footer_nbsp"  ]] && echo "Pretty NBSP footer row matches expected bytes"      || echo "Pretty NBSP footer row MISMATCH: $actual_footer_nbsp vs $expected_footer_nbsp"

case "$ascii_charset_hex" in
    *${N}*) echo "ASCII charset suppression FAILED (NBSP found)" ;;
    *)      echo "ASCII charset suppresses NBSP" ;;
esac
