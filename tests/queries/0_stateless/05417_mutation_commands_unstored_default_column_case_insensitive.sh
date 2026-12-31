#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation takes `enable_case_insensitive_syntax` from the server profile, so `clickhouse-local` is used.
# The `DEFAULT` is read as written: `X` is neither ambiguous nor `x`.
$CLICKHOUSE_LOCAL --enable_case_insensitive_syntax 1 --multiquery "
CREATE TABLE t (id UInt8, X Int64, x Int64, arr Array(Int64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 2, 5, [3]);
ALTER TABLE t ADD COLUMN a Int64 DEFAULT arrayMap(v -> (v + 1 AS y), arr)[1] + X;
ALTER TABLE t UPDATE a = -1 WHERE 1, UPDATE x = 100 WHERE 1, MATERIALIZE COLUMN a SETTINGS mutations_sync = 2;
SELECT a FROM t;
"
