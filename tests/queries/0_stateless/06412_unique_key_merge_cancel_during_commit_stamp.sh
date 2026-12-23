#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY: a merge whose commit reply is lost is cancelled while the transaction log stamps the commit CSN
# on the merged part (the file is written, memory is not yet). The cancel checks the part's version metadata,
# which must not report the stamp in flight as corruption (`creation_csn mismatched`, an abort in debug builds).
# no-parallel: `transaction_force_unknown_state_after_commit`, `transaction_hold_unknown_state` and
# `version_metadata_pause_before_set_info` are server-wide.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

cleanup() {
    # The pause first: a paused transaction log stalls every transaction.
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT version_metadata_pause_before_set_info" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT transaction_force_unknown_state_after_commit" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT transaction_hold_unknown_state" 2>/dev/null || true
    $CLICKHOUSE_CLIENT --query "SYSTEM START MERGES uk_stamp" 2>/dev/null || true
}
trap cleanup EXIT

# `$1`'s active parts that hold rows, oldest first, as the list SYSTEM SCHEDULE MERGE takes.
data_parts() {
    $CLICKHOUSE_CLIENT --query "
        SELECT arrayStringConcat(groupArray(concat('''', name, '''')), ', ') FROM (
            SELECT name FROM system.parts
            WHERE database = currentDatabase() AND table = '$1' AND active AND rows > 0 ORDER BY min_block_number)
        FORMAT TSVRaw"
}

# Returns once the server has logged a message matching SQL condition `$1`, described by `$2`. From the
# server's log: a background merge has no client to send its logs to.
wait_for_server_log() {
    for _ in {1..240}; do
        logged=$($CLICKHOUSE_CLIENT --query "
            SYSTEM FLUSH LOGS text_log;
            SELECT count() FROM system.text_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND $1")
        [[ "$logged" -gt 0 ]] && return
        sleep 0.5
    done
    echo "the server never logged $2"
    exit 1
}

$CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS uk_stamp SYNC"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE uk_stamp (id UInt64, v String)
    ENGINE = MergeTree UNIQUE KEY (id) ORDER BY id SETTINGS merge_selector_algorithm = 'Manual'"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_stamp SELECT number, 'a' FROM numbers(0, 5)"
$CLICKHOUSE_CLIENT --query "INSERT INTO uk_stamp SELECT number, 'b' FROM numbers(3, 5)"
uuid=$($CLICKHOUSE_CLIENT --query "
    SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'uk_stamp'")

# The merge's commit lands in Keeper and its reply is dropped; the hold keeps the transaction log from
# resolving it.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT transaction_hold_unknown_state"
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT transaction_force_unknown_state_after_commit"
$CLICKHOUSE_CLIENT --query "SYSTEM SCHEDULE MERGE uk_stamp PARTS $(data_parts uk_stamp)"
wait_for_server_log "query_id LIKE '$uuid::%' AND message LIKE '%lost the commit reply, waiting%'" "the merge's wait"
merged=$($CLICKHOUSE_CLIENT --query "
    SELECT result_part_name FROM system.merges WHERE database = currentDatabase() AND table = 'uk_stamp'")
[[ -n "$merged" ]] || { echo "no merge of uk_stamp in system.merges"; exit 1; }
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT transaction_force_unknown_state_after_commit"

# The transaction log stamps the merged part's CSN on disk and stops before memory takes it.
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT version_metadata_pause_before_set_info"
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT transaction_hold_unknown_state"
$CLICKHOUSE_CLIENT --max_execution_time 120 --query "
    SYSTEM WAIT FAILPOINT version_metadata_pause_before_set_info PAUSE"
wait_for_server_log "message LIKE '%($uuid)|$merged, stored metadata content:%' AND match(message, 'creation_csn: [1-9]')" \
    "the merged part's commit CSN stored on disk"
[[ $($CLICKHOUSE_CLIENT --query "
    SELECT creation_csn FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_stamp' AND name = '$merged'") == 0 ]] \
    || { echo "the pause does not hold the merged part's stamp"; exit 1; }
echo "stamp_on_disk_not_in_memory"

# Cancelled, the merge leaves its wait and checks the merged part's version metadata.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP MERGES uk_stamp"
for i in {1..60}; do
    [[ $($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.merges WHERE database = currentDatabase() AND table = 'uk_stamp'") == 0 ]] \
        && break
    [[ $i == 60 ]] && { echo "merge never left the wait"; exit 1; }
    sleep 0.5
done
wait_for_server_log "message LIKE '%{$uuid::%' AND message LIKE '%(UNKNOWN_STATUS_OF_TRANSACTION)%'" \
    "the merge's UNKNOWN_STATUS_OF_TRANSACTION"
echo "merge_left_the_wait"
$CLICKHOUSE_CLIENT --query "SELECT 'server_alive'"

# The transaction committed: the merged part is the one visible part.
$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT version_metadata_pause_before_set_info"
for i in {1..240}; do
    [[ $($CLICKHOUSE_CLIENT --query "
        SELECT count() FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_stamp' AND creation_csn = 0") == 0 ]] && break
    [[ $i == 240 ]] && { echo "the transaction log never resolved the merge"; exit 1; }
    sleep 0.5
done
$CLICKHOUSE_CLIENT --query "
    SELECT 'parts', count() FROM system.parts
    WHERE database = currentDatabase() AND table = 'uk_stamp' AND active AND rows > 0"
$CLICKHOUSE_CLIENT --query "SELECT 'rows', groupArray((id, v)) FROM (SELECT id, v FROM uk_stamp ORDER BY id)"

$CLICKHOUSE_CLIENT --query "SYSTEM START MERGES uk_stamp"
$CLICKHOUSE_CLIENT --query "DROP TABLE uk_stamp SYNC"
