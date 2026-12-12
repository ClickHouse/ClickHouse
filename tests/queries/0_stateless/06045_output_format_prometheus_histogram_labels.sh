#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -o pipefail
# The formatter can reorder equal buckets and counts across label sets.
$CLICKHOUSE_LOCAL --multiquery <<'SQL' | sed '/^$/d' | LC_ALL=C sort
SELECT name, type, labels, value, timestamp
FROM values('position UInt8, name String, type String, labels Map(String, String), value UInt64, timestamp UInt64',
    (1, 'requests', 'histogram', map('le', '1', 'method', 'GET', 'region', 'us'), 1, 0),
    (2, 'requests', 'histogram', map('le', '+Inf', 'method', 'POST', 'region', 'us'), 7, 1234),
    (3, 'requests', 'histogram', map('le', '+Inf', 'method', 'PUT', 'region', 'us'), 9, 0),
    (4, 'requests', 'histogram', map('region', 'eu', 'count', '', 'method', 'GET'), 4, 1235),
    (5, 'requests', 'histogram', map('count', '', 'method', 'GET', 'region', 'us'), 5, 0),
    (6, 'requests', 'histogram', map('count', '', 'region', 'us', 'method', 'PUT'), 9, 0),
    (7, 'requests', 'histogram', map('count', '', 'method', 'HEAD', 'region', ''), 11, 0),
    (8, 'requests', 'histogram', map('le', '+Inf', 'method', 'HEAD'), 11, 0),
    (9, 'requests', 'histogram', map('count', '', 'method', 'DELETE', 'region', ''), 13, 0))
ORDER BY position
FORMAT Prometheus;
SQL
