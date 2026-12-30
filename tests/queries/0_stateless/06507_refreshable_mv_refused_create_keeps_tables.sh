#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: a refreshable view without APPEND needs a database that can exchange tables.
# no-replicated-database: such a database refuses this view for another reason.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A refused refreshable view creates no inner table and drops no table with one of the names that it uses.

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE src (a UInt64) ENGINE = Memory;
CREATE TABLE base (a UInt64) ENGINE = Memory;

CREATE TABLE \`.tmp.inner_id.$uuid\` ENGINE = Memory AS SELECT 1 AS a;
CREATE TABLE \`.inner_id.$uuid\` ENGINE = Memory AS SELECT 2 AS a;
CREATE MATERIALIZED VIEW v UUID '$uuid' REFRESH AFTER 1 YEAR
    ENGINE = Buffer(currentDatabase(), 'base', 1, 100, 100, 100, 100, 100000, 100000) EMPTY AS SELECT a FROM src; -- { serverError BAD_ARGUMENTS }
SELECT 'older table', a FROM \`.tmp.inner_id.$uuid\`;
SELECT 'older table', a FROM \`.inner_id.$uuid\`;

DROP TABLE \`.tmp.inner_id.$uuid\`, \`.inner_id.$uuid\`, base, src;
"
