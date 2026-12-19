#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Review fixes of the `q` dialect: trigonometric nulls, boolean `deltas` and `ratios`, char casts of nested lists,
# folds over nullable integers, the keys of a filtered `update`, and a comment without a space at the start of a script.

$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'SCRIPT'
SET enable_q_dialect = 1;
SET dialect = 'q';
null sin 0w;
sum sin 0w 0;
null cos 0w;
null tan 0w;
a:deltas 10b; a and a;
a:ratios 01b; a and a;
("c"$(65 66;67 68))~("AB";"CD");
"c"$65 66;
"c"$65;
select s:"c"$codes from ([] codes:(65 66;67 68));
f:{x+y}; f/[0;1 0N];
f:{x+y}; f\[0;1 0N];
f:{x+y}; f/[0;1 2];
({x+y}/[0;1 2])#1 2 3 4;
update y:sum x by g:1 div x from ([] x:0 1) where x>0;
update y:(sum;x) fby 1 div x from ([] x:0 1) where x>0;
SCRIPT

$CLICKHOUSE_LOCAL --enable_q_dialect=1 --dialect=q --query $'/comment\n1;'
