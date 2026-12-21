#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`

# A server tells the leader of a `leader_election` table that it reads the table with a file next to the lease.
# A request to the object storage can be applied after the server has given it up, so a removal of that file must
# never be followed by a write of the same key: the late removal would take away the registration that was written
# after it. So every instance of the table has a key of its own, the file is not removed when the server becomes
# the leader, an instance removes the files that the previous instances of the table on its server have left, and
# the file of the instance is removed when the table is dropped.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

endpoint="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
disk="disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = s3_plain_rewritable, enable_hard_links = 0, metadata_snapshot_enabled = 0, endpoint = '${endpoint}', access_key_id = clickhouse, secret_access_key = clickhouse)"

# The result of a query over the reader files of the table, which are the objects in the directory `<lease>_readers`.
function reader_files()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT $1 FROM s3('${endpoint}**', 'clickhouse', 'clickhouse', 'One')
        WHERE position(_path, '_readers/') > 0"
}

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;
CREATE TABLE elected (key Int32, value String) ENGINE = MergeTree ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1;
"

echo "reader files of a new table: $(reader_files 'count()')"
file_of_first_instance=$(reader_files 'any(_path)')

# Wait until the only node of the table becomes the leader.
while clickhouse_test_time_left; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO elected SELECT number, toString(number) FROM numbers(100)" 2>/dev/null && break
    sleep 1
done

echo "reader files of the leader: $(reader_files 'count()')"
[[ -n "$file_of_first_instance" && $(reader_files 'any(_path)') == "$file_of_first_instance" ]] && echo 'the leader has kept its file'

$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected SYNC;
ATTACH TABLE elected;
"

echo "reader files after the table is attached again: $(reader_files 'count()')"
file_of_second_instance=$(reader_files 'any(_path)')
[[ -n "$file_of_second_instance" && "$file_of_second_instance" != "$file_of_first_instance" ]] && echo 'it is the file of the new instance'

$CLICKHOUSE_CLIENT -m -q "
SELECT count(), sum(key) FROM elected;
DROP TABLE elected SYNC;
"

echo "reader files after the table is dropped: $(reader_files 'count()')"
