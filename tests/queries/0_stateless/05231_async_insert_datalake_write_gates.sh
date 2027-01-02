#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-replicated-database
# Tag no-fasttest: delta-kernel, Iceberg, Paimon and SFTP pull in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.
# Tag no-replicated-database: kept for PaimonLocal, which no other test exercises without it.

# Regression test for https://github.com/ClickHouse/ClickHouse/issues/120717
# An asynchronous insert that does not wait is refused before it is queued when the flush could not write its rows.
# It used to be acknowledged, and the rows were lost in the flush.
# What the definer of a view changes is tested in 05231_async_insert_view_definer_write_gates.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_async_gates"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"
mkdir -p "${ROOT}"
cp -r "${CUR_DIR}/data_minio/paimon_no_partition" "${ROOT}/paimon"

# The adaptive timeout could make each of the inserts that wait take seconds.
ASYNC_WAIT=(--async_insert=1 --wait_for_async_insert=1
            --async_insert_use_adaptive_busy_timeout=0 --async_insert_busy_timeout_max_ms=10)
# The timeout is long enough for a wrongly accepted insert to be still in the queue when the queue is checked.
ASYNC_NOWAIT=(--async_insert=1 --wait_for_async_insert=0
              --async_insert_use_adaptive_busy_timeout=0 --async_insert_busy_timeout_max_ms=300000)
QUEUED="SELECT 'must not be queued', query FROM system.asynchronous_inserts WHERE position(query, currentDatabase()) > 0"

${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=1 --allow_delta_lake_create_table=1 --allow_experimental_paimon_storage_engine=1 -q "
    CREATE TABLE t_delta (id Int32) ENGINE = DeltaLakeLocal('${ROOT}/delta', Parquet);
    CREATE TABLE t_iceberg (id Int32) ENGINE = IcebergLocal('${ROOT}/iceberg/');
    CREATE TABLE t_paimon ENGINE = PaimonLocal('${ROOT}/paimon');
    CREATE TABLE t_sftp (k UInt64) ENGINE = SFTP('sftp://user@127.0.0.1:1/file.csv', 'CSV');
    CREATE TABLE t_globs (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_*.parquet', 'clickhouse', 'clickhouse', Parquet);
    CREATE TABLE t_archive (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}.zip :: data.parquet', 'clickhouse', 'clickhouse', Parquet);
    CREATE TABLE t_plain (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_plain.parquet', 'clickhouse', 'clickhouse', Parquet);

    CREATE TABLE t_src (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_delta TO t_delta AS SELECT id FROM t_src;
    CREATE TABLE t_chain (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_chain TO t_src AS SELECT id FROM t_chain;
    CREATE TABLE a_src ENGINE = Alias('t_src');

    CREATE TABLE t_gone_src (id Int32) ENGINE = Null;
    CREATE TABLE t_gone (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_gone TO t_gone AS SELECT id FROM t_gone_src;
    DROP TABLE t_gone;

    CREATE TABLE t_loop (id Int32) ENGINE = Null;
    CREATE TABLE a_loop ENGINE = Alias('t_loop');
    CREATE MATERIALIZED VIEW mv_loop TO a_loop AS SELECT id FROM t_loop;
    CREATE TABLE t_ring (id Int32) ENGINE = Null;
    CREATE TABLE t_ring_2 (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_ring TO t_ring_2 AS SELECT id FROM t_ring;
    CREATE MATERIALIZED VIEW mv_ring_2 TO t_ring AS SELECT id FROM t_ring_2;
"

echo '-- refused before they are queued'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --allow_delta_lake_writes=0 --allow_insert_into_iceberg=0 --allow_experimental_paimon_storage_engine=1 -q "
    INSERT INTO t_delta VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_iceberg VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    -- These two engines have no writer at all.
    INSERT INTO t_paimon VALUES (1); -- { serverError NOT_IMPLEMENTED }
    INSERT INTO t_sftp VALUES (1); -- { serverError NOT_IMPLEMENTED }
    INSERT INTO t_globs VALUES (1); -- { serverError DATABASE_ACCESS_DENIED }
    INSERT INTO t_archive VALUES (1); -- { serverError NOT_IMPLEMENTED }

    INSERT INTO FUNCTION deltaLakeLocal('${ROOT}/delta') VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO FUNCTION s3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_tf_*.parquet', 'clickhouse', 'clickhouse', Parquet, 'k UInt64') VALUES (1); -- { serverError DATABASE_ACCESS_DENIED }
    -- Only an explicit cluster function builds the cluster storage for an insert.
    INSERT INTO FUNCTION s3Cluster('test_shard_localhost', 'http://localhost:11111/test/${CLICKHOUSE_DATABASE}_cl_*.parquet', 'clickhouse', 'clickhouse', Parquet, 'k UInt64') VALUES (1); -- { serverError DATABASE_ACCESS_DENIED }

    -- The flush writes the target of a view, the views that depend on a table, and what is behind an Alias.
    INSERT INTO mv_delta VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_src VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_chain VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO mv_chain VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO a_src VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_gone_src VALUES (1); -- { serverError UNKNOWN_TABLE }
    -- The synchronous insert is not tried here: it fails only when it runs out of stack, which can take minutes.
    INSERT INTO t_loop VALUES (1); -- { serverError TOO_DEEP_RECURSION }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }

    -- This setting covers neither the view that the insert names nor a cycle.
    SET materialized_views_ignore_errors = 1;
    INSERT INTO mv_delta VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }

    ${QUEUED};
    SELECT count() FROM t_delta;

    SELECT '-- accepted, plain object storage that can be written to';
    INSERT INTO t_plain VALUES (1);

    SELECT '-- synchronous inserts are refused too';
    SET async_insert = 0, materialized_views_ignore_errors = 0;
    INSERT INTO t_delta VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_paimon VALUES (1); -- { serverError NOT_IMPLEMENTED }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }
    SET materialized_views_ignore_errors = 1;
    INSERT INTO mv_delta VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }
"

# The result of this flush depends on the endpoint, so it is not checked.
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_plain" 2>/dev/null || true

echo '-- accepted when the writes are enabled'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --allow_delta_lake_writes=1 --allow_insert_into_iceberg=1 -q "
    INSERT INTO t_delta VALUES (1);
    SELECT 'delta', count() FROM t_delta;
    INSERT INTO mv_delta VALUES (2);
    SELECT 'delta, through a view', count() FROM t_delta;
    INSERT INTO t_chain VALUES (3);
    SELECT 'delta, two views below the source', count() FROM t_delta;
    INSERT INTO t_iceberg VALUES (1);
    SELECT 'iceberg', count() FROM t_iceberg;

    -- A refreshable view reads its source on its own schedule, so an insert into the source does not write it.
    SELECT '-- accepted, the flush does not write the view';
    SET allow_delta_lake_writes = 0;
    CREATE TABLE t_refresh_src (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW rmv_delta REFRESH EVERY 1 YEAR APPEND TO t_delta EMPTY AS SELECT id FROM t_refresh_src;
    INSERT INTO t_refresh_src VALUES (1);
    INSERT INTO t_gone_src SETTINGS ignore_materialized_views_with_dropped_target_table = 1 VALUES (1);
"

# An insert that skips a view logs a warning.
echo '-- accepted, the errors of these views are ignored'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --send_logs_level=fatal --materialized_views_ignore_errors=1 \
    --allow_delta_lake_writes=0 --allow_delta_lake_create_table=1 --allow_insert_into_iceberg=0 -q "
    -- One target is dropped, and the other view fails behind an Alias while the data is written.
    CREATE TABLE t_ignore (id Int32) ENGINE = Memory;
    CREATE TABLE t_ignore_gone (id Int32) ENGINE = Null;
    CREATE TABLE a_delta ENGINE = Alias('t_delta');
    CREATE MATERIALIZED VIEW mv_ignore_gone TO t_ignore_gone AS SELECT id FROM t_ignore;
    CREATE MATERIALIZED VIEW mv_ignore_alias TO a_delta AS SELECT id FROM t_ignore;
    DROP TABLE t_ignore_gone;
    INSERT INTO t_ignore VALUES (1);
    SELECT 'dropped, behind an alias', count() FROM t_ignore;

    -- The same with a view behind the Alias.
    CREATE TABLE t_ignore_alias (id Int32) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_ignore_alias_src TO a_src AS SELECT id FROM t_ignore_alias;
    INSERT INTO t_ignore_alias VALUES (1);
    SELECT 'a view behind an alias', count() FROM t_ignore_alias;

    -- A target that refuses the write does not keep the other views from being written.
    CREATE TABLE t_ignore_refused (id Int32) ENGINE = Memory;
    CREATE TABLE t_ignore_healthy (id Int32) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_ignore_refused TO t_delta AS SELECT id FROM t_ignore_refused;
    CREATE MATERIALIZED VIEW mv_ignore_healthy TO t_ignore_healthy AS SELECT id FROM t_ignore_refused;
    INSERT INTO t_ignore_refused SETTINGS async_insert = 0 VALUES (1);
    INSERT INTO t_ignore_refused VALUES (1);
    SELECT 'refused', (SELECT count() FROM t_ignore_refused), (SELECT count() FROM t_ignore_healthy);

    -- A view whose target has no metadata is skipped together with the cycle behind it.
    SET allow_delta_lake_writes = 1;
    CREATE TABLE t_skip (id Int32) ENGINE = Memory;
    CREATE TABLE t_skip_mid (id Int32) ENGINE = DeltaLakeLocal('${ROOT}/skip', Parquet);
    CREATE MATERIALIZED VIEW mv_skip TO t_skip_mid AS SELECT id FROM t_skip;
    CREATE MATERIALIZED VIEW mv_skip_behind TO t_skip AS SELECT id FROM t_skip_mid;
    INSERT INTO t_skip SETTINGS delta_lake_snapshot_version = 1000, async_insert = 0 VALUES (1);
    INSERT INTO t_skip SETTINGS delta_lake_snapshot_version = 1000 VALUES (1);
    SELECT 'behind a skipped view', count() FROM t_skip;
"

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE mv_delta, mv_chain, mv_gone, mv_loop, mv_ring, mv_ring_2, rmv_delta;
    DROP TABLE mv_ignore_gone, mv_ignore_alias, mv_ignore_alias_src, mv_ignore_refused, mv_ignore_healthy, mv_skip, mv_skip_behind;
    DROP TABLE a_src, a_loop, a_delta, t_src, t_chain, t_gone_src, t_loop, t_ring, t_ring_2, t_refresh_src;
    DROP TABLE t_ignore, t_ignore_alias, t_ignore_refused, t_ignore_healthy, t_skip, t_skip_mid;
    DROP TABLE t_delta, t_iceberg, t_paimon, t_sftp, t_globs, t_archive, t_plain;
"
