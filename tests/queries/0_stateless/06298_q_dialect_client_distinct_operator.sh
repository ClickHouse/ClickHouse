#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In q, `?` is an operator (monadic `distinct`), not the AI chat command of the client.
$CLICKHOUSE_LOCAL --enable_q_dialect=1 --dialect=q --query '?1 2 1'
$CLICKHOUSE_LOCAL --enable_q_dialect=1 --dialect=q --query '? 3 3 4'
