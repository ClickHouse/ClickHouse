#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: the ALTER runs with no user there, as in 06418.

# Both `ATTACH` and `FETCH` wait for the remote query to succeed before publishing any parts.
#
# The query of the other server is BACKUP ... TO Client. It sends the backup while it runs and its result,
# one row, at the end. The user of the other server has a limit that this row exceeds, so the query fails
# after the last byte of the backup. The source table also has a mutation that is not finished:
# its file is in the backup after the data parts, and the destination table does not read it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
remote_user="remote_user_06422_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $remote_user"
${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS fetch_end_src;
DROP TABLE IF EXISTS fetch_end_dst;
CREATE TABLE fetch_end_src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE fetch_end_dst (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO fetch_end_src VALUES (1, 'original');
SYSTEM STOP MERGES fetch_end_src;
ALTER TABLE fetch_end_src UPDATE s = 'updated' WHERE id = 1 SETTINGS mutations_sync = 0;
CREATE USER $remote_user NOT IDENTIFIED;
GRANT BACKUP ON $db.fetch_end_src TO $remote_user;
"

fetch="ALTER TABLE fetch_end_dst FETCH PARTITION ALL FROM remote('127.0.0.1', $db.fetch_end_src, '$remote_user', '')"

attach=${fetch/FETCH/ATTACH}

echo "the query of the other server ends with an error"
${CLICKHOUSE_CLIENT} -q "ALTER USER $remote_user SETTINGS max_result_bytes = 1, result_overflow_mode = 'throw'"
${CLICKHOUSE_CLIENT} -q "$fetch" 2>&1 | grep -o -m1 'TOO_MANY_ROWS_OR_BYTES' | head -1
${CLICKHOUSE_CLIENT} -q "$attach" 2>&1 | grep -o -m1 'TOO_MANY_ROWS_OR_BYTES' | head -1
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM fetch_end_dst"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'fetch_end_dst'"

echo "the query of the other server succeeds"
${CLICKHOUSE_CLIENT} -q "ALTER USER $remote_user SETTINGS NONE"
${CLICKHOUSE_CLIENT} -q "$attach"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM fetch_end_dst"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE fetch_end_src;
DROP TABLE fetch_end_dst;
DROP USER $remote_user;
"
