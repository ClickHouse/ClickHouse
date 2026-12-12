#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A comment after the `;` of a query of the `q` dialect belongs to that query: it does not start a block comment that
# would hide the rest of the script. A lone `/` at the beginning of a line starts a block comment, while an indented one
# is a comment to the end of its line.

$CLICKHOUSE_LOCAL --queries-file /dev/stdin <<'SCRIPT'
SET enable_q_dialect = 1;
SET dialect = 'q';
1; /
2;
3; / a comment
  /
4;
/
5;
\
6;
SCRIPT
echo "exit code $?"
