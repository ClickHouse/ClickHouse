#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a full ATTACH TABLE is not replicated

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# The full ATTACH TABLE logs a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The refresh of a materialized view repeats the stored definition of its target as it is, even a `joinGet` table argument that
# a new projection refuses.

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT -q "
CREATE TABLE jx (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
INSERT INTO jx VALUES (1, 1);
ATTACH TABLE t UUID '$uuid' (k UInt8, PROJECTION p (SELECT joinGet(concat('${CLICKHOUSE_DATABASE}', '.jx'), 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv REFRESH EVERY 100 YEAR TO t EMPTY AS SELECT toUInt8(1) AS k;
SYSTEM REFRESH VIEW mv;
SYSTEM WAIT VIEW mv;
SELECT replaceAll(query, currentDatabase(), 'db') FROM system.projections WHERE database = currentDatabase() AND table = 't';
SELECT DISTINCT COLUMNS('^joinGet') FROM mergeTreeProjection(currentDatabase(), t, p);
"
