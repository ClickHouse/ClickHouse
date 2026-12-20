#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The built-in `/docs` documentation search page shows, at the bottom of the page of a regular function,
# its declarative signature: the types of the arguments it accepts and the type of its result, such as
# `round(T : Number, [NativeInteger]) -> T`. The signatures are not a part of `system.documentation`, so
# the page reads them from the `signature` column of `system.functions`. This guards that the served page
# is wired up for it, and that the query it sends works and finds the signatures of documented functions.

URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}"

PAGE="$(${CLICKHOUSE_CURL} -sS "${URL}/docs")"

# The page is served.
echo "$PAGE" | grep -oF 'ClickHouse <span class="accent">Reference</span>' | head -n1

# The signature is shown on the page of a regular function only ...
echo "$PAGE" | grep -oF "if (row.type === 'Function') {" | head -n1
echo "$PAGE" | grep -oF 'showSignature(body, row.name);' | head -n1

# ... where it is appended under a label, one alternative per line, with its own highlighting.
echo "$PAGE" | grep -oF 'function appendSignature' | head -n1
echo "$PAGE" | grep -oF "textContent = 'Signature'" | head -n1
echo "$PAGE" | grep -oF 'function splitSignature' | head -n1
echo "$PAGE" | grep -oF "code.className = 'language-signature'" | head -n1

# The query that the page sends to read the signatures.
# shellcheck disable=SC2016
QUERY="$(echo "$PAGE" | sed -n 's/^.*const SIGNATURES_QUERY = `\([^`]*\)`;.*$/\1/p')"
echo "$QUERY"

# It returns the signature of a function, and of an alias: under the name of the alias, which is the name of its page.
${CLICKHOUSE_CLIENT} --query "
    SELECT name, signature LIKE '(%) -> %'
    FROM ($QUERY)
    WHERE name IN ('round', 'ceiling')
    ORDER BY name"

# There are documented regular functions with a signature for the page to show.
${CLICKHOUSE_CLIENT} --query "
    SELECT count() > 0
    FROM system.documentation
    WHERE type = 'Function' AND name IN (SELECT name FROM ($QUERY))"
