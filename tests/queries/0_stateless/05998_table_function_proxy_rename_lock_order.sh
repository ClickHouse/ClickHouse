#!/usr/bin/env bash

# Renaming a table created `AS view(...)` after its first read must not take the lock that the first
# read holds while the view's query resolves a table in the same database.
# The view's body is stored as written, so the source table has to be qualified.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --query "
CREATE TABLE src (x UInt8) ENGINE = Memory;
INSERT INTO src VALUES (1);
CREATE TABLE t AS view(SELECT x FROM ${CLICKHOUSE_DATABASE}.src);
SELECT * FROM t;
CREATE OR REPLACE TABLE t AS view(SELECT x FROM ${CLICKHOUSE_DATABASE}.src);
SELECT * FROM t;
RENAME TABLE t TO t2;
SELECT * FROM t2;
DROP TABLE t2;
DROP TABLE src;
"
