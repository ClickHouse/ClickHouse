#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A full-definition ATTACH of a KeeperMap table is checked against the columns stored in Keeper, like CREATE.

path="'/${CLICKHOUSE_DATABASE}/stored_columns'"
mismatched_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")
matching_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")
${CLICKHOUSE_CLIENT} -m -q "
    CREATE TABLE original (k UInt64, v String) ENGINE = KeeperMap($path) PRIMARY KEY k;
    CREATE TABLE checked (k UInt64, v UInt64) ENGINE = KeeperMap($path) PRIMARY KEY k; -- { serverError BAD_ARGUMENTS }
    ATTACH TABLE mismatched UUID '$mismatched_uuid' (k UInt64, v UInt64) ENGINE = KeeperMap($path) PRIMARY KEY k; -- { serverError BAD_ARGUMENTS }
    ATTACH TABLE matching UUID '$matching_uuid' (k UInt64, v String) ENGINE = KeeperMap($path) PRIMARY KEY k;
    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
    DROP TABLE matching;
    DROP TABLE original;
"
