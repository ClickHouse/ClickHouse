#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: edits a file in the table data directory, which needs the server on the local disk.

# A `mutation_*.txt` file cut right after the `tid:` marker must be rejected on load instead of being read
# as a non-transactional mutation: otherwise an uncommitted transactional mutation could be replayed as an
# ordinary one after a restart.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS t_truncated_tid;
CREATE TABLE t_truncated_tid (id UInt64, value String) ENGINE = MergeTree ORDER BY id SETTINGS disk = 'default';
INSERT INTO t_truncated_tid VALUES (1, 'a');
ALTER TABLE t_truncated_tid UPDATE value = 'b' WHERE id = 1 SETTINGS mutations_sync = 1;
"

data_path=$($CLICKHOUSE_CLIENT -q "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 't_truncated_tid'")
mutation_file=$(ls "$data_path" | grep '^mutation_.*\.txt$' | head -n1)

$CLICKHOUSE_CLIENT -q "DETACH TABLE t_truncated_tid"

cp "$data_path/$mutation_file" "$data_path/$mutation_file.orig"
printf 'tid:' >> "$data_path/$mutation_file"

$CLICKHOUSE_CLIENT -q "ATTACH TABLE t_truncated_tid" 2>&1 | grep -o -m1 'CANNOT_PARSE_INPUT_ASSERTION_FAILED'

mv "$data_path/$mutation_file.orig" "$data_path/$mutation_file"

$CLICKHOUSE_CLIENT -q "
ATTACH TABLE t_truncated_tid;
SELECT value FROM t_truncated_tid;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_truncated_tid';
DROP TABLE t_truncated_tid;
"
