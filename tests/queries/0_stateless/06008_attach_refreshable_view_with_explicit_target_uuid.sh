#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A full-definition `ATTACH` of a refreshable materialized view refuses an explicit UUID of its target, as `CREATE`
# does, also when a table with that UUID exists. The server does not support such an `ATTACH`, so it runs in
# clickhouse-local.

uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")
view_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT generateUUIDv4()")
${CLICKHOUSE_LOCAL} --allow_materialized_view_with_bad_select=1 -m -q "
CREATE DATABASE d ENGINE = Atomic;
USE d;
CREATE TABLE source (x UInt64) ENGINE = Memory;
CREATE TABLE target (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other UUID '$uuid' (x UInt64) ENGINE = MergeTree ORDER BY x;

ATTACH MATERIALIZED VIEW mv UUID '$view_uuid' REFRESH EVERY 1 HOUR TO target UUID '$uuid' (x UInt64)
EMPTY AS SELECT x FROM source; -- { serverError BAD_ARGUMENTS }
"

${CLICKHOUSE_CLIENT} --database_replicated_allow_explicit_uuid=1 --allow_materialized_view_with_bad_select=1 -m -q "
CREATE TABLE source (x UInt64) ENGINE = Memory;
CREATE TABLE target (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other UUID '$uuid' (x UInt64) ENGINE = MergeTree ORDER BY x;

CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 HOUR TO target UUID '$uuid' (x UInt64)
EMPTY AS SELECT x FROM source; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'mv';
"
