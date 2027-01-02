#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `-0.` and `0.` are one key of a dictionary, so a source that compares keys as text has to be asked for the same text.
# An HTTP source gets the requested keys in the body of a POST request, and here the URL inserts that body into a table.

for layout in "COMPLEX_KEY_DIRECT()" "COMPLEX_KEY_CACHE(SIZE_IN_CELLS 128)"; do
    echo "$layout"
    lifetime=""
    [[ "$layout" == *CACHE* ]] && lifetime="LIFETIME(3600)"

    $CLICKHOUSE_CLIENT --query "
        CREATE TABLE requested (k String) ENGINE = Memory;
        CREATE DICTIONARY dict (k Float64, v String)
        PRIMARY KEY k
        SOURCE(HTTP(url '${CLICKHOUSE_URL}&async_insert=0&query=INSERT+INTO+requested+FORMAT+TSV' format 'TSV'))
        LAYOUT($layout) $lifetime;

        SELECT dictHas('dict', tuple(-0.)) FORMAT Null;
        SELECT DISTINCT k FROM requested;

        DROP DICTIONARY dict;
        DROP TABLE requested;
    "
done
