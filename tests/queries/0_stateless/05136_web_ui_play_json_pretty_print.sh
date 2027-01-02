#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In the Web UI, a selected cell of a `JSON` or `Map` column shows its value pretty-printed (two-space
# indentation) and highlighted, instead of the compact single line the row is rendered with.
# The rendering and its styling are written in different places of the page and nothing fails
# when they drift apart: a token class the script emits but the stylesheet does not style is
# silently unhighlighted, and a palette variable defined for one theme only is silently missing
# in the other. This test pins those contracts on the served page. The rendering itself (the layout,
# and the value kept verbatim) is executed by the integration test `test_play_json_pretty_print`.

PLAY_PAGE=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/play")

UNINDENTED_PAGE=$(echo "$PLAY_PAGE" | sed -e 's/^[[:space:]]*//')

# The pretty-printer is applied to `JSON` and `Map` columns with unique names. A duplicate
# could send a namesake's value through the wrong parser because cells are keyed by name.
PRETTY_PRINTER=$(echo "$PLAY_PAGE" | sed -n '/^function prettyPrintJSON(/,/^}/p')
echo "$PRETTY_PRINTER" | grep -c '^function prettyPrintJSON('
echo "$UNINDENTED_PAGE" \
    | grep -A 1 -x -F 'this._column_pretty_type[elem.name] = !this._duplicate_columns.has(elem.name)' \
    | grep -c -x -F '&& unwrapped_type.match(/^(?:JSON|Map)\b/)?.[0];'

# Every token class the pretty-printer emits is styled inside the pretty-printed block.
for cls in $(echo "$PRETTY_PRINTER" | grep -o -E "'json-[a-z]+'" | tr -d "'" | sort -u)
do
    if echo "$UNINDENTED_PAGE" | grep -q -F ".json-pretty .${cls} {"
    then
        echo "${cls} is emitted and styled"
    else
        echo "${cls} is emitted but not styled"
    fi
done

# The selected cell's overlay is color-inverted, so the pretty-printed block inverts itself back and
# has its own palette; every variable of that palette is defined for both themes (twice on the page).
echo "$UNINDENTED_PAGE" | grep -A 2 -x -F -m1 '.json-pretty' | grep -o -F -m1 'filter: invert(1);'
for var in $(echo "$UNINDENTED_PAGE" | grep -o -E 'var\(--json-[a-z]+\)' | grep -o -E -- '--json-[a-z]+' | sort -u)
do
    echo "${var}: $(echo "$UNINDENTED_PAGE" | grep -c -E "^${var}: ")"
done

# Expanding on selection has its counterpart on both ways the selection leaves a cell (moving to
# another cell and clearing it), so a cell never stays pretty-printed once deselected.
echo "$UNINDENTED_PAGE" | grep -c -x -F 'this._expandValue(td);'
echo "$UNINDENTED_PAGE" | grep -c -x -F 'this._collapseValue(this._current_selected_cell);'
