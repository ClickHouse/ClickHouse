#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: the PromQL grammar requires ANTLR4 which is disabled in the fast-test build.
# no-replicated-database: the experimental TimeSeries table engine does not round-trip through DatabaseReplicated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In PromQL `#` starts a comment until the end of the line, but the SQL lexer only knows a `#` comment
# when a space follows it, so a `;` in `up #keep ; comment` must not end the PromQL statement.
$CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 -m -q "
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES
    ('up', map('instance', 'host1'), [(toDateTime64(1700000000, 3), 30)]),
    ('up', map('instance', 'host2'), [(toDateTime64(1700000000, 3), 10)]);
"

promql_client()
{
    $CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --dialect promql \
        --promql_table ts --promql_evaluation_time 1700000000 "$@"
}

echo "-- a semicolon in a comment without a space after #"
promql_client -q $'up{instance="host1"} #keep ; comment\n' | cut -f1,3

echo "-- a semicolon in a comment with a space after #"
promql_client -q $'up{instance="host1"} # keep ; comment\n' | cut -f1,3

echo "-- an apostrophe in a comment"
promql_client -q $'sum(up) #don\'t ; stop\n' | cut -f1,3

echo "-- a semicolon in a string literal"
promql_client -q 'up{instance=~"host1;x|host2"}' | cut -f1,3

echo "-- a comment followed by the rest of the query"
promql_client -q $'sum(\n  up #keep ; comment\n)' | cut -f1,3

echo "-- a comment the SQL lexer reads past the end of the statement is an error, not a wrong split"
promql_client -q $'sum(up) #it\'s\n; sum(up) #x\'y\n' 2>&1 | grep -o -m1 'Cannot find the end of the PromQL statement'

echo "-- max_query_size crossed only after a semicolon in a comment"
promql_client --max_query_size 50 -q $'sum(up #keep ; comment\n+ up + up + up + up + up + up + up + up + up)' 2>&1 \
    | grep -o -m1 'Max query size exceeded'

echo "-- multiple statements: each one runs, the parse of one does not skip the rest"
promql_client -m -q $'up{instance="host1"}; up{instance="host2"} #a ; b\n; sum(up)' | cut -f1,3

echo "-- several semicolons in one comment, then another statement"
promql_client -m -q $'up{instance="host1"} #a;b;c\n; sum(up)' | cut -f1,3

echo "-- multiple statements in clickhouse-local, with SET statements between them"
$CLICKHOUSE_LOCAL --allow_experimental_time_series_table 1 -m -q "
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES ('up', map('instance', 'host1'), [(toDateTime64(1700000000, 3), 5)]);
SET dialect = 'promql';
SET promql_table = 'ts';
SET promql_evaluation_time = 1700000000;
up #x ; y
;
up * 2;
SET dialect = 'clickhouse';
SELECT 'done';
" | cut -f1,3

echo "-- a leading PromQL #comment does not skip the query"
promql_client -q $'#comment\nup{instance="host1"}' | cut -f1,3

echo "-- multiple leading PromQL #comments, with semicolons inside"
promql_client -q $'  #first; ignored\n\t#second\nup{instance="host2"}' | cut -f1,3

echo "-- a CR-terminated PromQL #! comment does not swallow the query"
promql_client -q $'#!comment\rup{instance="host1"}' | cut -f1,3

echo "-- a CR-terminated PromQL # comment does not swallow the query"
promql_client -q $'# comment\rup{instance="host2"}' | cut -f1,3

echo "-- a PromQL #comment between statements"
promql_client -m -q $'up{instance="host1"};\n#between; ignored\nup{instance="host2"}' | cut -f1,3

echo "-- a CR-terminated PromQL # comment between statements"
promql_client -m -q $'up{instance="host1"};# comment\rup{instance="host2"}' | cut -f1,3

echo "-- a CR-terminated PromQL #! comment between statements"
promql_client -m -q $'up{instance="host1"};#!comment\rup{instance="host2"}' | cut -f1,3

echo "-- a CR-terminated PromQL comment between statements in clickhouse-local"
$CLICKHOUSE_LOCAL --allow_experimental_time_series_table 1 -m -q $'CREATE TABLE ts ENGINE = TimeSeries; SET dialect = \'promql\'; SET promql_table = \'ts\'; SET promql_evaluation_time = 1700000000;\nvector(1);# comment\rvector(2)' | cut -f1,3

echo "-- a CR-terminated PromQL comment before a statement whose semicolon is on the next line"
$CLICKHOUSE_LOCAL --allow_experimental_time_series_table 1 -m -q $'CREATE TABLE ts ENGINE = TimeSeries; SET dialect = \'promql\'; SET promql_table = \'ts\'; SET promql_evaluation_time = 1700000000;\nvector(1);# comment\rvector(2)\n;vector(3)' | cut -f1,3

echo "-- a CR-terminated comment immediately after SET dialect enters PromQL"
$CLICKHOUSE_LOCAL --allow_experimental_time_series_table 1 -m -q $'CREATE TABLE ts ENGINE = TimeSeries; SET promql_table = \'ts\'; SET promql_evaluation_time = 1700000000; SET dialect = \'promql\';\r# comment\rvector(1)\n;vector(2)' | cut -f1,3

echo "-- a trailing PromQL #comment at EOF"
promql_client -m -q $'up{instance="host1"};\n#last' | cut -f1,3

echo "-- only PromQL #comments at EOF"
promql_client -q $'#first\n \t#second' && echo "comment-only input skipped"

echo "-- trailing SQL comments and mixed comment-only input"
promql_client -m -q 'vector(1); -- note' | cut -f1,3
promql_client -m -q $'vector(2);\n/* outer /* inner */ end */\n-- note' | cut -f1,3
promql_client -q $'#first\r-- second\n/* third */' && echo "mixed comments skipped"

echo "-- a multiline SQL comment followed by a CR-terminated PromQL comment"
promql_client -m -q $'vector(3); /* a\nb */ #next\rvector(4)' | cut -f1,3

echo "-- a same-line SQL test hint applies to the preceding PromQL statement"
promql_client -m -q $'SET promql_table = \'missing_promql_table\';\nup; -- { serverError UNKNOWN_TABLE }\nSET dialect = \'clickhouse\';\nSELECT \'hint applied\';'
promql_client -m -q $'SET promql_table = \'missing_promql_table\';\r\nup; -- { serverError UNKNOWN_TABLE }\r\nSET dialect = \'clickhouse\';\r\nSELECT \'CRLF hint applied\';'
promql_client -m -q $'SET promql_table = \'missing_promql_table\';\r\nup; // { serverError UNKNOWN_TABLE }\r\nSET dialect = \'clickhouse\';\r\nSELECT \'CRLF slash hint applied\';'

echo "-- malformed PromQL after a #comment is rejected"
if promql_client -q $'#comment\nup{' >/dev/null 2>&1; then
    echo "unexpected success"
else
    echo "malformed PromQL rejected"
fi

echo "-- a standard SQL # comment is unchanged"
$CLICKHOUSE_CLIENT -q $'# comment\nSELECT 1'

$CLICKHOUSE_CLIENT -q "DROP TABLE ts"
