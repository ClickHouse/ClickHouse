#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SQL UDF bodies are text expanded into a running query: under `enable_case_insensitive_identifiers` they are lower-cased
# and resolve through the case-insensitive fallback, including a subquery inside the body over a mixed-case table.
# SQL UDFs are global objects, so a `.sh` test scopes their names to its database.

F_IN="${CLICKHOUSE_DATABASE}_in_mixed"
F_G="${CLICKHOUSE_DATABASE}_g"

$CLICKHOUSE_CLIENT -n -q "
DROP FUNCTION IF EXISTS ${F_IN};
DROP FUNCTION IF EXISTS ${F_G};
DROP TABLE IF EXISTS MixedT;

SET enable_case_insensitive_identifiers = 1;

SELECT '-- a SQL UDF body with a subquery over a mixed-case table resolves through the fallback (I2)';
CREATE TABLE MixedT (Id UInt32) ENGINE = Memory;
INSERT INTO MixedT VALUES (3);
CREATE FUNCTION ${F_IN} AS (x) -> x IN (SELECT Id FROM MixedT);
SELECT ${F_IN}(3), ${F_IN}(4);
"

$CLICKHOUSE_CLIENT -q "SELECT '-- a UDF whose parameters differ only in case fails when called with the setting on'"
$CLICKHOUSE_CLIENT -n -q "
SET enable_case_insensitive_identifiers = 1;
CREATE FUNCTION ${F_G} AS (X, x) -> X * 10 + x;
SELECT ${F_G}(1, 2);
" 2>&1 | grep -o -m1 "BAD_ARGUMENTS" || true

$CLICKHOUSE_CLIENT -n -q "
DROP FUNCTION IF EXISTS ${F_IN};
DROP FUNCTION IF EXISTS ${F_G};
DROP TABLE IF EXISTS MixedT;
"
