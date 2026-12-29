#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-parallel, no-replicated-database, no-random-detach
# Tag no-fasttest: the Paimon engine is built only with Avro
# Tag zookeeper: Paimon incremental read keeps its cursor and its processing lock in Keeper
# Tag no-parallel: SYSTEM ENABLE FAILPOINT is system-global, a second copy would resume this read
# Tag no-replicated-database: the test addresses one replica's Keeper nodes by their literal path
# Tag no-random-detach: a read of the table is parked on a failpoint while the next queries run, and a query that
#   reattaches the table waits for the parked read, which the test resumes only after that query
#
# Releasing the Paimon processing lock is fail-closed: the owning read removes the node only
# while it is still the ephemeral that read created, carrying the token that read wrote. A read
# is parked between collecting its batch and committing its watermark, and the lock node is put
# into each of the three states a session takeover leaves behind: reaped, taken over by another
# consumer, re-stamped with a foreign token.
#
# Expected, per docs/reference/engines/table-engines/integrations/paimon.mdx ("Rewinding the
# warehouse": a read whose commit is no longer conditioned on what it observed fails with
# INVALID_STATE, delivers nothing and leaves in place what it found) and PR #117630: the read
# refuses to advance the watermark, the cleanup leaves the other consumer's node exactly as it
# found it, and the cursor stays unset, so the next read still delivers the snapshot in full.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

FP=paimon_incremental_read_pause_before_watermark_commit
K="/clickhouse/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/paimon_lock_release"
LOCK="${K}/processing_lock"
DIR="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_lock_release"
OUT="${CLICKHOUSE_TMP}/paimon_lock_release_${CLICKHOUSE_DATABASE}.out"

cleanup() {
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT ${FP}" 2>/dev/null || true
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS paimon_lock_release" 2>/dev/null || true
    ${CLICKHOUSE_KEEPER_CLIENT} -q "rmr '${K}'" > /dev/null 2>&1 || true
    rm -rf "${DIR}" "${OUT}"
}
# The cursor under K outlives the table: a run that reused it would never reach the failpoint.
cleanup
trap cleanup EXIT

# A Paimon table with one APPEND snapshot holding one row, written by hand: the first
# incremental read of it collects a batch and therefore reaches the watermark commit.
mkdir -p "${DIR}/schema" "${DIR}/snapshot" "${DIR}/manifest" "${DIR}/bucket-0"
${CLICKHOUSE_CLIENT} -q "INSERT INTO FUNCTION file('${DIR}/bucket-0/data.parquet', 'Parquet', 'data String') VALUES ('INSIDE_TABLE')"
SIZE=$(wc -c < "${DIR}/bucket-0/data.parquet")
echo '{"version":3,"id":0,"highestFieldId":0,"partitionKeys":[],"primaryKeys":[],"options":{},"timeMillis":0,"fields":[{"id":0,"name":"data","type":"STRING NOT NULL"}]}' > "${DIR}/schema/schema-0"
echo -n '1' > "${DIR}/snapshot/LATEST"
echo '{"id":1,"schemaId":0,"baseManifestList":"manifest-list-1","deltaManifestList":"manifest-list-1","commitUser":"test","commitIdentifier":0,"commitKind":"APPEND","timeMillis":0}' > "${DIR}/snapshot/snapshot-1"

${CLICKHOUSE_CLIENT} -q "
INSERT INTO FUNCTION file('${DIR}/manifest/manifest-list-1', 'Avro',
    '_FILE_NAME String, _FILE_SIZE Int64, _NUM_ADDED_FILES Int64, _NUM_DELETED_FILES Int64,
     _PARTITION_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)), _SCHEMA_ID Int64')
VALUES ('manifest-1', 1, 1, 0, ('', '', [0]), 0);
INSERT INTO FUNCTION file('${DIR}/manifest/manifest-1', 'Avro',
    '_KIND Int32, _PARTITION String, _BUCKET Int32, _TOTAL_BUCKETS Int32,
     _FILE Tuple(_FILE_NAME String, _FILE_SIZE Int64, _ROW_COUNT Int64, _MIN_KEY String, _MAX_KEY String,
         _KEY_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)),
         _VALUE_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)),
         _MIN_SEQUENCE_NUMBER Int64, _MAX_SEQUENCE_NUMBER Int64, _SCHEMA_ID Int64, _LEVEL Int32,
         _EXTRA_FILES Array(String), _CREATION_TIME Nullable(DateTime64(6)), _DELETE_ROW_COUNT Nullable(Int64),
         _EMBEDDED_FILE_INDEX Nullable(String), _FILE_SOURCE Nullable(Int8), _VALUE_STATS_COLS Array(Int64))')
VALUES (0, unhex('00000000'), 0, 1,
    ('data.parquet', ${SIZE}, 1, '', '', ('', '', [0]), ('', '', [0]), 0, 0, 0, 0, [], NULL, NULL, NULL, NULL, []));
SET enable_paimon_storage_engine = 1;
CREATE TABLE paimon_lock_release (data String) ENGINE = PaimonLocal('${DIR}', 'Parquet')
SETTINGS paimon_incremental_read = 1, paimon_keeper_path = '${K}', paimon_replica_name = 'r1';
"

# Park a read on its collected batch, with its processing lock held.
park_read() {
    ${CLICKHOUSE_CLIENT} -q "SYSTEM ENABLE FAILPOINT ${FP}"
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM paimon_lock_release SETTINGS use_query_cache = 0" > "${OUT}" 2>&1 &
    READER=$!
    ${CLICKHOUSE_CLIENT} --max_execution_time 120 -q "SYSTEM WAIT FAILPOINT ${FP} PAUSE"
}

# Let it commit, and put the error code name it fails with into ERR. `wait` only reaches a job
# of the shell that started it, so this must not run in a command substitution.
resume_read() {
    ${CLICKHOUSE_CLIENT} -q "SYSTEM DISABLE FAILPOINT ${FP}"
    wait "${READER}" || true
    ERR=$(grep -o -m1 -E 'INVALID_STATE' "${OUT}" || echo 'committed')
}

# What the cleanup left behind at the lock path.
lock_state() {
    ${CLICKHOUSE_CLIENT} -q "
        SELECT if(count() = 0, 'absent', any(value)) FROM system.zookeeper
        WHERE path = '${K}' AND name = 'processing_lock'
        SETTINGS use_query_cache = 0"
}

# Keeper reaped the ephemeral lock of an expired session.
park_read
${CLICKHOUSE_KEEPER_CLIENT} -q "rm '${LOCK}'"
resume_read
echo "reaped ${ERR} $(lock_state)"

# Another consumer acquired the lock after that.
park_read
${CLICKHOUSE_KEEPER_CLIENT} -q "rm '${LOCK}'"
${CLICKHOUSE_KEEPER_CLIENT} -q "create '${LOCK}' 'foreign-consumer'"
resume_read
echo "taken_over ${ERR} $(lock_state)"
${CLICKHOUSE_KEEPER_CLIENT} -q "rm '${LOCK}'"

# The node is still this session's, but it no longer carries this read's token.
park_read
${CLICKHOUSE_KEEPER_CLIENT} -q "set '${LOCK}' 'foreign-token'"
resume_read
echo "retokened ${ERR} $(lock_state)"
${CLICKHOUSE_KEEPER_CLIENT} -q "rm '${LOCK}'"

# The cursor was never advanced, so the snapshot is still delivered in full, exactly once. These
# two reads are the same query with different results by design, so the query cache is pinned off
# (it is on in the cache-enabled stress runs); every read above pins it off for the same reason.
echo "undisturbed $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM paimon_lock_release SETTINGS use_query_cache = 0")"
echo "consumed $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM paimon_lock_release SETTINGS use_query_cache = 0")"
