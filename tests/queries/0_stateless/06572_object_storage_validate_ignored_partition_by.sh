#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database
# Tag no-fasttest: needs S3
# Tag atomic-database: ATTACH with a UUID, and a refreshable view without APPEND

# Without a partition strategy an object storage table ignores PARTITION BY, but CREATE TABLE rejects an invalid expression in it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

engine_glob="ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_*.parquet', format = Parquet)"
engine_none="ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}_1.parquet', format = Parquet, partition_strategy = 'none')"
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

# A full ATTACH logs a warning.
$CLICKHOUSE_CLIENT --send_logs_level=error -m -q "
    CREATE TABLE t_invalid (id UInt64, v String) $engine_glob PARTITION BY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }
    CREATE TABLE t_invalid (id UInt64, v String) $engine_none PARTITION BY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }

    CREATE TABLE t_valid (id UInt64, v String) $engine_glob PARTITION BY (v, _path);
    ALTER TABLE t_valid MODIFY COMMENT 'x';

    -- A stored definition with an invalid clause still loads, can be restored, and a refreshable view can re-create it.
    ATTACH TABLE t_old UUID '$uuid' (id UInt64, v String) $engine_none PARTITION BY nonexistent;
    DETACH TABLE t_old;
    ATTACH TABLE t_old;
    BACKUP TABLE t_old TO Memory('b') FORMAT Null;
    RESTORE TABLE t_old AS t_old_restored FROM Memory('b') FORMAT Null;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 100 YEAR TO t_old EMPTY AS SELECT 1::UInt64 AS id, 'a' AS v SETTINGS s3_truncate_on_insert = 1;
    SYSTEM REFRESH VIEW rmv;
    SYSTEM WAIT VIEW rmv;
    SELECT * FROM t_old;

    -- The glob matches the file that the refresh wrote, so the columns are inferred from it.
    CREATE TABLE t_invalid $engine_glob PARTITION BY nonexistent; -- { serverError UNKNOWN_IDENTIFIER }
    CREATE TABLE t_inferred $engine_glob PARTITION BY v;

    -- A Hive partition column of the path must be in the column list, also if the path is listed to detect the format.
    INSERT INTO FUNCTION s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}/year=2020/data', format = Parquet) SELECT 1::UInt64 AS id;
    CREATE TABLE t_invalid (id UInt64) ENGINE = S3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}/year=*/data') PARTITION BY year; -- { serverError UNKNOWN_IDENTIFIER }

    DROP TABLE rmv, t_inferred, t_old_restored, t_old, t_valid;
"
