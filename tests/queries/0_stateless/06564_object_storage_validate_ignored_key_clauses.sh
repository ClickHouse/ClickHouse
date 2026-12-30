#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database
# Tag no-fasttest: needs S3
# Tag atomic-database: ATTACH with a UUID, and a refreshable view without APPEND over a table that is not replicated

# The object storage engines ignore ORDER BY, PRIMARY KEY and SAMPLE BY, but CREATE TABLE rejects an invalid expression in them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

engine="ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet', format = Parquet)"
engine_attached="ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_attached.parquet', format = Parquet)"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

# A full ATTACH logs a warning.
$CLICKHOUSE_CLIENT --send_logs_level=error -m -q "
    CREATE TABLE t_invalid (id UInt64, v String) $engine ORDER BY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }
    CREATE TABLE t_invalid (id UInt64, v String) $engine PRIMARY KEY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }
    CREATE TABLE t_invalid (id UInt64, v String) $engine ORDER BY id SAMPLE BY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }

    CREATE TABLE t_tuple (id UInt64, v String) $engine ORDER BY tuple();
    CREATE TABLE t_valid (id UInt64, v String) $engine PRIMARY KEY id ORDER BY (id, v) SAMPLE BY id;
    INSERT INTO t_valid SETTINGS s3_truncate_on_insert = 1 VALUES (2, 'b'), (1, 'a');
    SELECT * FROM t_valid ORDER BY id;

    -- The columns are inferred from the file.
    CREATE TABLE t_inferred $engine ORDER BY (id, _path);
    CREATE TABLE t_invalid $engine ORDER BY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }

    -- A stored definition with invalid clauses still loads, and a refresh can still re-create it.
    ATTACH TABLE t_attached UUID '$uuid' (id UInt64, v String) $engine_attached PRIMARY KEY nonexistent ORDER BY nonexistent SAMPLE BY nonexistent;
    DETACH TABLE t_attached;
    ATTACH TABLE t_attached;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 100 YEAR TO t_attached EMPTY AS SELECT 3::UInt64 AS id, 'c' AS v SETTINGS s3_truncate_on_insert = 1;
    SYSTEM REFRESH VIEW rmv;
    SYSTEM WAIT VIEW rmv;
    SELECT * FROM t_attached;

    DROP TABLE rmv, t_attached, t_inferred, t_valid, t_tuple;
"
