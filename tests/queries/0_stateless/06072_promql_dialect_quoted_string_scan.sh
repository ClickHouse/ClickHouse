#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: the PromQL grammar requires ANTLR4 which is disabled in the fast-test build.
# no-replicated-database: the experimental TimeSeries table engine does not round-trip through DatabaseReplicated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Under the promql dialect the raw query text is prescanned with the PromQL lexical rules to find the
# `;` that ends one statement of a multi-statement input, because a `;` inside a PromQL string literal
# does not end it (src/Parsers/Prometheus/ParserPrometheusQuery.cpp, PromQLStatementEndFinder).
# The string rules are the STRING rule of the project's own PromQL grammar
# (src/Parsers/Prometheus/grammar/PromQLLexer.g4, lines 66-71):
#     STRING : '\'' (~('\'' | '\\' | '\n') | '\\' ~'\n')* '\''
#            | '"'  (~('"'  | '\\' | '\n') | '\\' ~'\n')* '"'
#            | '`' (~'`')* '`' ;
# so `'...'` and `"..."` take backslash escapes and cannot contain a line feed, while a backtick
# string is raw: a backslash is an ordinary byte and a line feed stays inside the string.
# Every input below is a two-statement input whose `;` sits inside, or right behind, a string literal,
# so where the first statement ends - and with it every result asserted here - follows from that scan.

$CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 -m <<'EOF'
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('up', map('instance', 'host1'), [(toDateTime64(1700000000, 3), 30)]),
    ('up', map('instance', 'a;b'), [(toDateTime64(1700000000, 3), 11)]),
    ('up', map('instance', 'c;d'), [(toDateTime64(1700000000, 3), 22)]),
    ('up', map('instance', 'e";f'), [(toDateTime64(1700000000, 3), 33)]),
    ('up', map('instance', 'h\n;i'), [(toDateTime64(1700000000, 3), 55)]);
EOF

promql_client()
{
    $CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --dialect promql \
        --promql_table ts --promql_evaluation_time 1700000000 -m "$@"
}
# Column 1 is the tag map, column 3 the sample value; the timestamp column is dropped on purpose.
# Two rows mean the input was split at the `;` that follows the first statement; one row, no row or an
# error would mean the scan put the statement end somewhere else.

echo "-- an apostrophe opens a string, so the ; in it belongs to the matcher value"
promql_client -q "up{instance='a;b'} ; up{instance=\"host1\"}" | cut -f1,3

echo "-- a backtick opens a string too, so the ; in it belongs to the matcher value"
promql_client -q 'up{instance=`c;d`} ; up{instance="host1"}' | cut -f1,3

echo "-- a backslash escapes the quote, so the string goes on and the ; is still inside it"
promql_client -q 'up{instance="e\";f"} ; up{instance="host1"}' | cut -f1,3

echo "-- a backtick string is raw: the line feed and the ; behind it stay inside the value"
promql_client -q 'up{instance=`h
;i`} ; up{instance="host1"}' | cut -f1,3

# The two inputs below end the first statement at the `;`, at a place where the SQL lexer, which knows
# neither raw strings nor the line-feed rule, still has an unclosed token. The statement end is then
# ambiguous and the parser reports that instead of guessing (ParserPrometheusQuery.cpp, the throw after
# the lookahead loop). Had the `;` been swallowed into the string, the input would be a single
# statement and the error would be the PromQL lexer error CANNOT_PARSE_PROMQL_QUERY instead.

echo "-- in a raw string a backslash escapes nothing, so the backtick behind it closes the string"
promql_client -q 'up{instance=`g\`} ; up{instance="host1"}' 2>&1 | grep -o -m1 SYNTAX_ERROR

echo "-- a line feed ends a quoted string, so the ; on the next line ends the statement"
promql_client -q 'up{instance="host1
; up{instance="host1"}' 2>&1 | grep -o -m1 SYNTAX_ERROR

$CLICKHOUSE_CLIENT -q "DROP TABLE ts"
