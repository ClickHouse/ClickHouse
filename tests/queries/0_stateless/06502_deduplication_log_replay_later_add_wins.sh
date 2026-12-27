#!/usr/bin/env bash

# The logs of the deduplication of a `MergeTree` table are replayed in the order of their numbers, and a later `ADD` of
# the same block id replaces the earlier one. A former `leader_election` leader may upload its log after its successor
# has dropped the part of a block without knowing its id and inserted the block again: then the log with the smaller
# number binds the id to the dropped part. Keeping that `ADD` would make the removal of the dropped part forget the id,
# and a retry of the insert would not be deduplicated. Such logs are written here by hand.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${path}"
mkdir -p "${path}"

${CLICKHOUSE_LOCAL} --path "${path}" -m -q "
CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS non_replicated_deduplication_window = 100;
INSERT INTO t VALUES (1);
INSERT INTO t VALUES (2);
"

logs_dir=$(${CLICKHOUSE_LOCAL} --path "${path}" -q "SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 't'")deduplication_logs

# The block id of the first insert, bound now to the part of the second one by a log with a greater number.
block_id=$(head -n 1 "${logs_dir}/deduplication_log_1.txt" | cut -f 3)
printf '1\tall_2_2_0\t%s\n' "${block_id}" > "${logs_dir}/deduplication_log_2.txt"

# The removal of the first part keeps the id, which is bound to a live part, so the retry is deduplicated.
${CLICKHOUSE_LOCAL} --path "${path}" -m -q "
ALTER TABLE t DROP PART 'all_1_1_0';
INSERT INTO t VALUES (1);
SELECT count(), sum(x) FROM t;
"

rm -rf "${path}"
