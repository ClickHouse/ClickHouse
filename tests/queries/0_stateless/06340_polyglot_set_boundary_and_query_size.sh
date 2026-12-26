#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: polyglot requires Rust build

# Where a ClickHouse `SET` ends and where foreign input begins, under `dialect = 'polyglot'`.
# Expected behaviour: the `dialect`, `polyglot_dialect` and `max_query_size` documentation in
# src/Core/Settings.cpp (a `SET` stays plain SQL so that the dialect can be switched back;
# `max_query_size` bounds the query string the parser reads) and the contract comment in
# src/Parsers/Polyglot/ParserPolyglotQuery.cpp. A complete `SET` - with or without the closing `;` -
# is executed as ClickHouse SQL; a `SET` that parses but leaves trailing input stays a ClickHouse SET
# and is rejected as a whole; input past `max_query_size` is rejected before the transpiler sees it.
# The requests go over HTTP so that the server parses them: a client parses the text itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# One HTTP session, so that a `SET` executed under the polyglot dialect is observable afterwards.
# The session name carries the test database: parallel copies of the test must not share a session.
SESSION="polyglot_set_${CLICKHOUSE_DATABASE}"
# The dialect settings are URL parameters, so the settings randomizer cannot change them.
PG="${CLICKHOUSE_URL}&enable_polyglot_dialect=1&dialect=polyglot&polyglot_dialect=sqlite&session_id=${SESSION}"
PLAIN="${CLICKHOUSE_URL}&session_id=${SESSION}"

echo "--- a complete SET ends the statement and is executed ---"
${CLICKHOUSE_CURL} -sS "${PG}" -d "SET polyglot_dialect = 'mysql'"
${CLICKHOUSE_CURL} -sS "${PLAIN}" -d "SELECT getSetting('polyglot_dialect')"

echo "--- a complete SET closed by a semicolon is executed too ---"
${CLICKHOUSE_CURL} -sS "${PG}" -d "SET polyglot_dialect = 'postgresql';"
${CLICKHOUSE_CURL} -sS "${PLAIN}" -d "SELECT getSetting('polyglot_dialect')"

echo "--- a SET with trailing input stays a ClickHouse SET and is rejected as a whole ---"
${CLICKHOUSE_CURL} -sS "${PG}" -d "SET polyglot_dialect = 'duckdb' trailing_input" 2>&1 | grep -om1 'SYNTAX_ERROR'
${CLICKHOUSE_CURL} -sS "${PLAIN}" -d "SELECT getSetting('polyglot_dialect')"

echo "--- input longer than max_query_size is rejected before the transpiler, not after it ---"
# The same 76 bytes of foreign SQL, sent twice, changing nothing but the limit. The payload is a
# foreign INSERT with inline data, which the polyglot parser rejects with NOT_IMPLEMENTED only
# *after* transpiling it and parsing the result. The two limits must therefore report two
# different error codes: over the limit the size check rejects the text before the transpiler
# sees it, under the limit the very same text reaches the transpiler and the inline-data
# rejection follows. A rejection that happened after transpilation - a transpiler error, a failed
# parse of the transpiled SQL, the multi-statement check or the outer lexical check - would report
# the same code under both limits, so the differing codes pin the first rejection on the size check.
# The payload is one statement followed by a comment. The `;` is needed: the lexical shortcut in
# `tryParseQuery` scans only up to the first `;` and would otherwise report the oversized token
# itself, without ever calling the polyglot parser.
PAYLOAD="INSERT INTO t VALUES (1); -- padding that pushes this query past forty bytes"
${CLICKHOUSE_CURL} -sS "${PG}&max_query_size=40" -d "${PAYLOAD}" 2>&1 | grep -om1 'SYNTAX_ERROR'
${CLICKHOUSE_CURL} -sS "${PG}&max_query_size=1000" -d "${PAYLOAD}" 2>&1 | grep -om1 'NOT_IMPLEMENTED'

echo "--- foreign SQL within the limit is transpiled and executed ---"
${CLICKHOUSE_CURL} -sS "${PG}" -d "SELECT 'quick brown fox'"
