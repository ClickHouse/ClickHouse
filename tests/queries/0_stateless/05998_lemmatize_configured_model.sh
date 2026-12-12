#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: NLP functions are not built in the fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A lemmatizer configured in `<lemmatizers>` takes precedence over the built-in English model.

MODEL="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.bin"
CONFIG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"

# The smallest valid model: the 4-byte length of the tree, then the tree of a single rule,
# which removes the last 3 characters of every word and appends 'x'.
printf '\x04\x00\x00\x00\x00\x03\x01x' > "$MODEL"

cat > "$CONFIG" <<CONFIG
<clickhouse>
    <lemmatizers>
        <lemmatizer>
            <lang>en</lang>
            <path>${MODEL}</path>
        </lemmatizer>
        <lemmatizer>
            <lang>xx</lang>
            <path>${MODEL}</path>
        </lemmatizer>
    </lemmatizers>
</clickhouse>
CONFIG

QUERY="SELECT lemmatize('en', 'abiding'), lemmatize('en', 'wolves'), lemmatize('xx', 'hello') SETTINGS allow_experimental_nlp_functions = 1"

echo "configured"
$CLICKHOUSE_LOCAL --config-file "$CONFIG" --query "$QUERY"

echo "built-in"
$CLICKHOUSE_LOCAL --query "SELECT lemmatize('en', 'wolves') SETTINGS allow_experimental_nlp_functions = 1"
$CLICKHOUSE_LOCAL --query "$QUERY" 2>&1 | grep -o -m1 'INVALID_CONFIG_PARAMETER'

rm -f "$MODEL" "$CONFIG"
