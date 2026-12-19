#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In q, a `/` at the start of a line opens a comment: a script that starts with `/help` or `/man` is a comment
# followed by the program, not the client command for the documentation.
$CLICKHOUSE_LOCAL --enable_q_dialect=1 --dialect=q --query $'/help\n1;'
$CLICKHOUSE_LOCAL --enable_q_dialect=1 --dialect=q --query $'/man\n2;'
$CLICKHOUSE_LOCAL --enable_q_dialect=1 --dialect=q --query $'/help me\n3;'
