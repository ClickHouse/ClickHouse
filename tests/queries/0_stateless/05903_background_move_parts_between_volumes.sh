#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Background selection of MergeTree parts for a move between the volumes of a storage policy
# (MergeTreePartsMover::selectPartsForMove). Each of the two selection rules gets a table and a
# policy of its own, so that neither can stand in for the other: the free-space policy has
# move_factor = 1.0 and no TTL, the move-TTL policy has move_factor = 0, which leaves the TTL rule
# as the only way a part of it can be selected. A third table is eligible under both rules at once
# (move_factor = 1.0 and a move TTL), the case in which the TTL reservation wins and releases the
# space it no longer needs on the source disk; no claim is made about which rule moved that part.
#
# Expected behaviour, docs/reference/engines/table-engines/mergetree-family/mergetree.mdx:
#   * "move_factor - when the amount of available space gets lower than this factor, data
#      automatically starts to move on the next volume if any (by default, 0.1)."
#   * "In the background, parts are moved between volumes on the basis of the amount of free space
#      (move_factor parameter) according to the order the volumes are declared in the
#      configuration file. Data is never transferred from the last one and into the first one."
#   * "perform_ttl_move_on_insert - [...] If disabled then already expired data part is written
#      into a default volume and then right after moved to TTL volume."
#
# No policy of tests/config/ combines several volumes with a move_factor high enough for the
# free-space rule to fire (1.0 demands a volume with no used byte at all, which no filesystem that
# holds anything gives), so the test brings its own configuration and runs clickhouse-local on it.

WORK="${CLICKHOUSE_TMP}/background_move"
rm -rf "${WORK}"
mkdir -p "${WORK}"

cat > "${WORK}/config.yaml" <<EOF
storage_configuration:
    disks:
        free_first: {type: local, path: '${WORK}/ff/'}
        free_second: {type: local, path: '${WORK}/fs/'}
        ttl_first: {type: local, path: '${WORK}/tf/'}
        ttl_second: {type: local, path: '${WORK}/ts/'}
        both_first: {type: local, path: '${WORK}/bf/'}
        both_second: {type: local, path: '${WORK}/bs/'}
    policies:
        by_free_space:
            volumes: {first: {disk: free_first}, second: {disk: free_second}}
            move_factor: 1.0
        by_move_ttl:
            volumes: {first: {disk: ttl_first}, second: {disk: ttl_second, perform_ttl_move_on_insert: 0}}
            move_factor: 0
        by_both_rules:
            volumes: {first: {disk: both_first}, second: {disk: both_second, perform_ttl_move_on_insert: 0}}
            move_factor: 1.0
EOF

LOCAL="${CLICKHOUSE_LOCAL} --config-file ${WORK}/config.yaml --path ${WORK}/store"

# Moves are stopped while the three parts are written, so each of them is observed on the first
# volume of its policy: a second volume is reached by a background move and by nothing else.
${LOCAL} --query "
CREATE TABLE by_policy (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = 'by_free_space';

CREATE TABLE by_ttl (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x
TTL d + INTERVAL 1 DAY TO VOLUME 'second'
SETTINGS storage_policy = 'by_move_ttl';

CREATE TABLE by_both (d DateTime, x UInt64) ENGINE = MergeTree ORDER BY x
TTL d + INTERVAL 1 DAY TO VOLUME 'second'
SETTINGS storage_policy = 'by_both_rules';

SYSTEM STOP MOVES by_policy;
SYSTEM STOP MOVES by_ttl;
SYSTEM STOP MOVES by_both;

INSERT INTO by_policy VALUES (1);
-- The move TTL of these parts is already expired. now() is an absolute instant, so a randomized
-- session_timezone cannot shift the boundary.
INSERT INTO by_ttl VALUES (now() - INTERVAL 1 WEEK, 2);
INSERT INTO by_both VALUES (now() - INTERVAL 1 WEEK, 4);

SELECT 'parts on the first volumes while moves are stopped', count()
FROM system.parts
WHERE database = currentDatabase() AND active
  AND disk_name IN ('free_first', 'ttl_first', 'both_first');
"

# The wait. Moves are enabled again on the next start and the background mover of each table is
# scheduled by that start, so one long-lived clickhouse-local process stays alive and polls
# system.parts on a paced schedule: 0.1 s of sleep per round, at most 200 rounds, a deadline of
# about 20 s against the 0.3 s the moves take here. The round that first sees every first volume
# empty throws the marker, which ends the batch at once - so completion is established, not
# assumed: a batch that uses up its rounds or stops on another error reports its text and fails.
for _ in $(seq 1 200); do
    echo "SELECT sleepEachRow(0.05) FROM numbers(2) FORMAT Null;
          SELECT throwIf(count() = 0, 'MOVES_COMPLETE') FROM system.parts
          WHERE database = currentDatabase() AND active
            AND disk_name IN ('free_first', 'ttl_first', 'both_first') FORMAT Null;"
done > "${WORK}/wait.sql"
WAIT_LOG=$(${LOCAL} --queries-file "${WORK}/wait.sql" 2>&1 ||:)
if [[ "${WAIT_LOG}" != *MOVES_COMPLETE* ]]; then
    echo "the background moves did not complete before the deadline: ${WAIT_LOG}"
fi

${LOCAL} --query "
SELECT 'parts of the free-space-rule table on its second volume', count()
FROM system.parts
WHERE database = currentDatabase() AND table = 'by_policy' AND active AND disk_name = 'free_second';

SELECT 'parts of the move-TTL-rule table on its second volume', count()
FROM system.parts
WHERE database = currentDatabase() AND table = 'by_ttl' AND active AND disk_name = 'ttl_second';

SELECT 'parts of the both-rules table on its second volume', count()
FROM system.parts
WHERE database = currentDatabase() AND table = 'by_both' AND active AND disk_name = 'both_second';

SELECT 'rows readable after the moves', count(), sum(x)
FROM (SELECT x FROM by_policy UNION ALL SELECT x FROM by_ttl UNION ALL SELECT x FROM by_both);
"

rm -rf "${WORK}"
