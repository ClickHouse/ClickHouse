#!/usr/bin/env bash

# Renaming a table defined `AS view(...)` after its first read must not take the lock that the first
# read holds while the view's query resolves a table in the same database.
# The view's body is stored as written, so the source table has to be qualified.
# A new `CREATE TABLE ... AS view(...)` creates a view, so the table is defined by a full `ATTACH`, which needs a
# `UUID` in an `Atomic` database; `CREATE OR REPLACE TABLE ... AS view(...)` then replaces it with a view.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

uuid=$(${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()")
# `send_logs_level=fatal` suppresses the "full table definition is not recommended" warning of a full `ATTACH`.
${CLICKHOUSE_CLIENT} --send_logs_level fatal --query "
CREATE TABLE src (x UInt8) ENGINE = Memory;
INSERT INTO src VALUES (1);
ATTACH TABLE t UUID '$uuid' (x UInt8) AS view(SELECT x FROM ${CLICKHOUSE_DATABASE}.src);
SELECT * FROM t;
CREATE OR REPLACE TABLE t AS view(SELECT x FROM ${CLICKHOUSE_DATABASE}.src);
SELECT * FROM t;
RENAME TABLE t TO t2;
SELECT * FROM t2;
DROP TABLE t2;
DROP TABLE src;
"
