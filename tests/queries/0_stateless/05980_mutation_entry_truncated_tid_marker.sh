#!/usr/bin/env bash

# A `mutation_*.txt` file cut right after the `tid:` marker must be rejected on load instead of being read
# as a non-transactional mutation: otherwise an uncommitted transactional mutation could be replayed as an
# ordinary one after a restart.
# The table lives in a private `clickhouse-local` data directory, so the test never touches the server's data.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

local_path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_local"
rm -rf "$local_path"
mkdir -p "$local_path"

$CLICKHOUSE_LOCAL --path "$local_path" -q "
CREATE TABLE t_truncated_tid (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_truncated_tid VALUES (1, 'a');
ALTER TABLE t_truncated_tid UPDATE value = 'b' WHERE id = 1 SETTINGS mutations_sync = 1;
"

mutation_file=$(find "$local_path" -name 'mutation_*.txt' | head -n1)

cp "$mutation_file" "$mutation_file.orig"
printf 'tid:' >> "$mutation_file"

# Every `clickhouse-local` run loads the table, and its mutations, from the data directory on startup.
$CLICKHOUSE_LOCAL --path "$local_path" -q "SELECT value FROM t_truncated_tid" 2>&1 | grep -o -m1 'CANNOT_PARSE_INPUT_ASSERTION_FAILED'

mv "$mutation_file.orig" "$mutation_file"

$CLICKHOUSE_LOCAL --path "$local_path" -q "
SELECT value FROM t_truncated_tid;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_truncated_tid';
"

rm -rf "$local_path"
