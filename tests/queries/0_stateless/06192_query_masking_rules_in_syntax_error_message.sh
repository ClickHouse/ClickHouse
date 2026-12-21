#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The excerpt of a query with a syntax error in the error message has its secrets hidden,
# but `query_masking_rules` are written for the text of the query as it is: they are applied to the excerpt first.
# The query is sent over HTTP, because the client parses it itself and shows its own error.
# The test server has the rule `TOPSECRET.TOPSECRET` -> `[hidden]`. Here the second half of the match touches a quote,
# so the excerpt is hidden from the quote, and the rule would no longer match the first half if it was applied after that.

$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" --data-binary "SELECT * FRM t WHERE x = TOPSECRET'TOPSECRET'" 2>&1 | grep -o 'Syntax error.*Expected'
$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" --data-binary "SELECT * FRM t WHERE x = TOPSECRET'TOPSECRET' AND y = 'a'" 2>&1 | grep -o 'Syntax error.*Expected'

# Without a match of the rule the secrets are hidden as usual.
# Do not use the word `TOPSECRET` here: the unmasked part of the excerpt goes to `system.errors`,
# and `00956_sensitive_data_masking` running in parallel checks that no error message contains it.
$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" --data-binary "SELECT * FRM t WHERE x = NOTSECRET'qwerty'" 2>&1 | grep -o 'Syntax error.*Expected'
