#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The sizes of a missing member are taken only from an array that the user may read in the destination.

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
query="SET send_logs_level = 'error'; SELECT k, n.b FROM buf"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE dst (k UInt8, \`n.a\` Array(UInt8)) ENGINE = MergeTree ORDER BY k;
INSERT INTO dst VALUES (1, [1, 2]);
CREATE TABLE buf (k UInt8, \`n.a\` Array(UInt8), \`n.b\` Array(Nullable(UInt8)))
ENGINE = Buffer(currentDatabase(), dst, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);

DROP USER IF EXISTS $user;
CREATE USER $user;
GRANT SELECT ON buf TO $user;
GRANT SELECT(k, \`n.b\`) ON dst TO $user;
"

$CLICKHOUSE_CLIENT --user "$user" -q "$query"
$CLICKHOUSE_CLIENT -q "GRANT SELECT(\`n.a\`) ON dst TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$query"

$CLICKHOUSE_CLIENT -q "DROP USER $user; DROP TABLE buf, dst"
