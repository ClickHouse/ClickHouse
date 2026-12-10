#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds; the test also writes to Minio

# The key of the Vortex metadata cache has the identity of the credentials of an S3 read: a hit answers without a
# request with them, so a reader allowed to list the objects but not to read them must not get the row count or the
# statistics of a footer that another reader has cached. The same object is read with the credentials `test`, then
# anonymously (`NOSIGN`, the test bucket is public), and then with each of them again: only the second read with the
# same credentials is a hit. A wildcard is used, so that the metadata comes from a listing, without a `HEAD` request.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_DATABASE}_06134"

# The hashes do not compress, so the file is well over the 64 KiB that Vortex reads to find its footer.
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION s3('http://localhost:11111/test/${dir}/data.vortex', 'test', 'testtest', 'Vortex')
    SELECT number AS x, cityHash64(number) AS h FROM numbers(20000) SETTINGS s3_truncate_on_insert = 1"

query() {
    ${CLICKHOUSE_CLIENT} --log_comment "06134-$1" --query "
        SELECT '$1', count(), min(x), max(x) FROM s3('http://localhost:11111/test/${dir}/*.vortex', $2, 'Vortex')"
}

query test "'test', 'testtest'"
query anonymous NOSIGN
query test-again "'test', 'testtest'"
query anonymous-again NOSIGN

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
# With parallel replicas the replicas read the file, so the events are in their queries and not in the initial one.
${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(any(log_comment), '06134-', ''), sum(ProfileEvents['VortexMetadataCacheHits']), sum(ProfileEvents['VortexMetadataCacheMisses'])
    FROM system.query_log
    WHERE type = 'QueryFinish' AND initial_query_id IN (
        SELECT query_id FROM system.query_log WHERE current_database = currentDatabase() AND log_comment LIKE '06134-%')
    GROUP BY initial_query_id
    ORDER BY min(event_time_microseconds)"
