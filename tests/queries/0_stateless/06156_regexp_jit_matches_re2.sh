#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The regular expression JIT (`compile_regular_expressions`) must give the results of RE2 for every pattern it compiles.
# Each pattern is evaluated by `match`, `extract`, `extractAll`, `replaceRegexpOne` and `replaceRegexpAll` with the JIT
# (compiled on the first use) and without it, over valid UTF-8 haystacks, and the results are compared.

HAYSTACKS="['', 'a', 'abc', 'aaa', 'abcabc', 'ab12cd345', '123', ' x y ', 'line1\nline2', '\n', 'foo.bar', 'FooBar', 'hello world', 'x-y_z', 'ab', 'aab', 'abb', 'abab', 'key=value; k2=v2', 'Привет мир', 'naïve café', 'Kelvin', 'kelvin', '日本語テキスト', 'aéb', 'tab\there', '((()))', '[x]', 'a+b*c?']"

# One pattern per line, as in an SQL string literal.
PATTERNS='
abc
^abc
abc$
^abc$
a.c
a.*c
a.+c
a.*?c
a.+?c
\\d+
\\d*
\\w+
\\s+
[a-c]+
[^a-c]+
[^a]*
.*
.+
ab?c
a{2}
a{2,3}
a{1,}
(a)(b)?(c)
(ab)+
(?:ab)?c
(\\d+)-?(\\d+)?
x(y)?
^(\\w+)\\s(\\w+)$
[0-9a-f]{2}
\\.
foo\\.bar
k=(\\w+)
[^;]+
[^ ]+
^.*$
.*$
^.
.$
é
caf.
[а-я]+
(?i)kelvin
(?i)abc
\\bworld
line\\d
.*?
\\D+
\\W+
\\S+
[.]
\\d{2,4}
[a-z]+\\d+
(\\w)(\\w)?
^(a|b)
[^\\n]+
.*\\d
a*
(a*)(b*)
'

function queries()
{
    local settings=$1
    while IFS= read -r pattern
    do
        [ -z "$pattern" ] && continue
        echo "SELECT '$pattern', groupArray(match(s, '$pattern')), groupArray(extract(s, '$pattern')), groupArray(extractAll(s, '$pattern')),"
        echo "    groupArray(replaceRegexpOne(s, '$pattern', '<\\\\0>')), groupArray(replaceRegexpAll(s, '$pattern', '<\\\\0>'))"
        echo "FROM (SELECT arrayJoin($HAYSTACKS) AS s) SETTINGS $settings;"
    done <<< "$PATTERNS"
}

jit=$(queries "compile_regular_expressions = 1, min_count_to_compile_regular_expression = 0" | ${CLICKHOUSE_CLIENT} 2>&1)
re2=$(queries "compile_regular_expressions = 0" | ${CLICKHOUSE_CLIENT} 2>&1)

diff <(echo "$jit") <(echo "$re2") && echo "OK"
echo "$re2" | wc -l
