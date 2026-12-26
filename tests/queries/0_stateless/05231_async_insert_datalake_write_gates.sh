#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-replicated-database
# Tag no-fasttest: delta-kernel, Iceberg, Paimon and SFTP pull in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.
# Tag no-replicated-database: kept for PaimonLocal, which no other test exercises without it.

# Regression test for https://github.com/ClickHouse/ClickHouse/issues/120717
# An asynchronous insert that does not wait is refused before it is queued when the flush could not write its rows.
# It used to be acknowledged, and the rows were lost in the flush.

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

    -- This setting covers neither a target that refuses the write nor a cycle.
    SET materialized_views_ignore_errors = 1;
    INSERT INTO t_src VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }

    ${QUEUED};
    SELECT count() FROM t_delta;
"

echo '-- synchronous inserts are refused too'
${CLICKHOUSE_CLIENT} --async_insert=0 --allow_delta_lake_writes=0 --allow_experimental_paimon_storage_engine=1 -q "
    INSERT INTO t_delta VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_paimon VALUES (1); -- { serverError NOT_IMPLEMENTED }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }
    SET materialized_views_ignore_errors = 1;
    INSERT INTO t_src VALUES (1); -- { serverError SUPPORT_IS_DISABLED }
    INSERT INTO t_ring VALUES (1); -- { serverError TOO_DEEP_RECURSION }
"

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
"

# A refreshable view reads its source on its own schedule, so an insert into the source does not write it.
echo '-- accepted, the flush does not write the view'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --allow_delta_lake_writes=0 -q "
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

    -- The metadata of the target is loaded before the target is asked.
    CREATE TABLE t_ignore_metadata (id Int32) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_ignore_metadata TO t_delta AS SELECT id FROM t_ignore_metadata;
    INSERT INTO t_ignore_metadata SETTINGS delta_lake_snapshot_version = 1000 VALUES (1);
    SELECT 'no metadata', count() FROM t_ignore_metadata;

    -- A view that is skipped hides the views behind its target, whatever they would do.
    SET allow_delta_lake_writes = 1;
    CREATE TABLE t_skip (id Int32) ENGINE = Memory;
    CREATE TABLE t_skip_mid (id Int32) ENGINE = DeltaLakeLocal('${ROOT}/skip', Parquet);
    CREATE MATERIALIZED VIEW mv_skip TO t_skip_mid AS SELECT id FROM t_skip;
    CREATE MATERIALIZED VIEW mv_skip_behind TO t_iceberg AS SELECT id FROM t_skip_mid;
    INSERT INTO t_skip SETTINGS delta_lake_snapshot_version = 1000, async_insert = 0 VALUES (1);
    INSERT INTO t_skip SETTINGS delta_lake_snapshot_version = 1000 VALUES (1);
    DROP VIEW mv_skip_behind;
    CREATE MATERIALIZED VIEW mv_skip_behind TO t_skip AS SELECT id FROM t_skip_mid;
    INSERT INTO t_skip SETTINGS delta_lake_snapshot_version = 1000, async_insert = 0 VALUES (1);
    INSERT INTO t_skip SETTINGS delta_lake_snapshot_version = 1000 VALUES (1);
    SELECT 'behind a skipped view', count() FROM t_skip;
"

# A view is written with the settings and the rights of its definer.
DEFINER_USER="definer_${CLICKHOUSE_DATABASE}"
DEFINER_USER_2="definer_2_${CLICKHOUSE_DATABASE}"
GONE_USER="gone_${CLICKHOUSE_DATABASE}"
UNRESOLVED_USER="unresolved_${CLICKHOUSE_DATABASE}"
URL_DATABASE="url_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE USER ${DEFINER_USER} IDENTIFIED WITH no_password SETTINGS allow_insert_into_iceberg = 1;
    CREATE USER ${DEFINER_USER_2} IDENTIFIED WITH no_password;
    CREATE USER ${GONE_USER} IDENTIFIED WITH no_password SETTINGS ignore_materialized_views_with_dropped_target_table = 1;
    CREATE USER ${UNRESOLVED_USER} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${DEFINER_USER}, ${DEFINER_USER_2}, ${GONE_USER}, ${UNRESOLVED_USER};
"

echo '-- accepted, the definer may write'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --allow_delta_lake_writes=1 -q "
    CREATE MATERIALIZED VIEW mv_iceberg_definer TO t_iceberg
        DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_src;
    INSERT INTO mv_iceberg_definer VALUES (2);
    SELECT 'iceberg, through a view', count() FROM t_iceberg;
    INSERT INTO t_src VALUES (3);
    SELECT 'iceberg, through a view on the source', count() FROM t_iceberg;

    -- An Alias starts an insert of its own, so the setting of the definer decides behind it.
    CREATE TABLE a_gone_src ENGINE = Alias('t_gone_src');
    CREATE TABLE t_gone_outer (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_gone_alias TO a_gone_src
        DEFINER = ${GONE_USER} SQL SECURITY DEFINER AS SELECT id FROM t_gone_outer;
    INSERT INTO t_gone_outer VALUES (1);
"

# The definer resolves the target of its view, and this one may not read files. Every scan of system.tables resolves it too,
# with all rights: the file must stay readable, or the scans of other tests fail.
echo '-- accepted, the error of a definer that cannot resolve the target is ignored'
${CLICKHOUSE_LOCAL} -q "SELECT 1::Int32 AS id FORMAT Parquet" > "${ROOT}/unresolved.parquet"
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --send_logs_level=fatal --materialized_views_ignore_errors=1 -q "
    CREATE DATABASE ${URL_DATABASE} ENGINE = URL('file://');
    GRANT SELECT, INSERT ON ${URL_DATABASE}.* TO ${UNRESOLVED_USER};
    CREATE TABLE t_unresolved (id Int32) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_unresolved TO ${URL_DATABASE}.\`${ROOT}/unresolved.parquet\`
        DEFINER = ${UNRESOLVED_USER} SQL SECURITY DEFINER AS SELECT id FROM t_unresolved;
    INSERT INTO t_unresolved SETTINGS async_insert = 0 VALUES (1);
    INSERT INTO t_unresolved VALUES (1);
    SELECT count() FROM t_unresolved;
"
${CLICKHOUSE_CLIENT} -q "DROP VIEW mv_unresolved SYNC; DROP DATABASE ${URL_DATABASE}"

# Each view that writes into an Alias starts an insert of its own behind it, so one table is written with two contexts.
# The order of the views is not defined, so each definer is the refused one once.
echo '-- refused when one of two definers behind an alias may not write, whichever it is'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "
    CREATE TABLE t_fork (id Int32) ENGINE = Null;
    CREATE TABLE t_hop (id Int32) ENGINE = Null;
    CREATE TABLE a_hop ENGINE = Alias('t_hop');
    CREATE MATERIALIZED VIEW mv_hop TO t_iceberg AS SELECT id FROM t_hop;
    CREATE MATERIALIZED VIEW mv_fork TO a_hop DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
    CREATE MATERIALIZED VIEW mv_fork_2 TO a_hop DEFINER = ${DEFINER_USER_2} SQL SECURITY DEFINER AS SELECT id FROM t_fork;

    INSERT INTO t_fork VALUES (4); -- { serverError SUPPORT_IS_DISABLED }
    ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = 0;
    ALTER USER ${DEFINER_USER_2} SETTINGS allow_insert_into_iceberg = 1;
    INSERT INTO t_fork VALUES (4); -- { serverError SUPPORT_IS_DISABLED }
    ${QUEUED};
"
echo '-- accepted when both may write'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --parallel_view_processing=0 -q "
    ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = 1;
    INSERT INTO t_fork VALUES (4);
    SELECT 'iceberg, two views behind an alias', count() FROM t_iceberg;
"

# Without the Alias there is one insert, which writes mv_hop with the context of one of the two views only.
# Which one is not defined, but it is the same in both insert modes: both are refused, or both write.
echo '-- both insert modes agree when one of two definers without an alias may not write'
${CLICKHOUSE_CLIENT} -q "
    DROP VIEW mv_fork SYNC; DROP VIEW mv_fork_2 SYNC;
    CREATE MATERIALIZED VIEW mv_fork TO t_hop DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
    CREATE MATERIALIZED VIEW mv_fork_2 TO t_hop DEFINER = ${DEFINER_USER_2} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
"
for refused in "${DEFINER_USER}" "${DEFINER_USER_2}"; do
    ${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --send_logs_level=fatal --ignore-error -q "
        ALTER USER ${DEFINER_USER}, ${DEFINER_USER_2} SETTINGS allow_insert_into_iceberg = 1;
        ALTER USER ${refused} SETTINGS allow_insert_into_iceberg = 0;
        INSERT INTO t_fork SETTINGS async_insert = 0 VALUES (5);
        INSERT INTO t_fork VALUES (5);
        SYSTEM FLUSH ASYNC INSERT QUEUE t_fork;
    " 2>&1 | grep -c 'SUPPORT_IS_DISABLED' | sed 's/^[02]$/agree/'
done
${CLICKHOUSE_CLIENT} -q "SELECT 'iceberg, two views without an alias', count() FROM t_iceberg"

# A view and an Alias report the refusal of their target only to a user who may insert into the target.
RESTRICTED_USER="restricted_${CLICKHOUSE_DATABASE}"
COLUMN_USER="column_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE a_archive ENGINE = Alias('t_archive');
    CREATE USER ${RESTRICTED_USER} IDENTIFIED WITH no_password;
    CREATE USER ${COLUMN_USER} IDENTIFIED WITH no_password;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.a_archive TO ${RESTRICTED_USER};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_src TO ${RESTRICTED_USER}, ${COLUMN_USER};
    GRANT INSERT(k) ON ${CLICKHOUSE_DATABASE}.t_archive TO ${COLUMN_USER};
    CREATE MATERIALIZED VIEW mv_archive_no_insert TO t_archive
        DEFINER = ${RESTRICTED_USER} SQL SECURITY DEFINER AS SELECT toUInt64(id) AS k FROM t_src;
    CREATE MATERIALIZED VIEW mv_archive_column TO t_archive
        DEFINER = ${COLUMN_USER} SQL SECURITY DEFINER AS SELECT toUInt64(id) AS k FROM t_src;
"
echo '-- the access check comes before the refusal'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --user "${RESTRICTED_USER}" -q "
    INSERT INTO a_archive SETTINGS async_insert = 0 VALUES (1); -- { serverError ACCESS_DENIED }
    INSERT INTO a_archive VALUES (1); -- { serverError ACCESS_DENIED }
"
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "
    INSERT INTO mv_archive_no_insert SETTINGS async_insert = 0 VALUES (1); -- { serverError ACCESS_DENIED }
    INSERT INTO mv_archive_no_insert VALUES (1); -- { serverError ACCESS_DENIED }
    -- Grants on all insertable columns are enough.
    INSERT INTO mv_archive_column VALUES (1); -- { serverError NOT_IMPLEMENTED }
    ${QUEUED};
"

# The result of the flush depends on the endpoint, so only the answer to the insert is checked.
echo '-- accepted, plain object storage that can be written to'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_plain VALUES (1)"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_plain" 2>/dev/null || true

# SYNC: a definer stays in use, and cannot be dropped, until its view is actually removed.
${CLICKHOUSE_CLIENT} -q "
    DROP VIEW mv_archive_no_insert SYNC; DROP VIEW mv_archive_column SYNC; DROP VIEW mv_iceberg_definer SYNC;
    DROP VIEW mv_gone_alias SYNC; DROP VIEW mv_fork SYNC; DROP VIEW mv_fork_2 SYNC;
    DROP USER ${DEFINER_USER}, ${DEFINER_USER_2}, ${GONE_USER}, ${UNRESOLVED_USER}, ${RESTRICTED_USER}, ${COLUMN_USER};
    DROP TABLE mv_delta, mv_chain, mv_gone, mv_loop, mv_ring, mv_ring_2, rmv_delta, mv_hop;
    DROP TABLE mv_ignore_gone, mv_ignore_alias, mv_ignore_alias_src, mv_ignore_metadata, mv_skip, mv_skip_behind;
    DROP TABLE a_src, a_loop, a_delta, a_gone_src, a_hop, a_archive;
    DROP TABLE t_src, t_chain, t_gone_src, t_gone_outer, t_loop, t_ring, t_ring_2, t_refresh_src, t_fork, t_hop;
    DROP TABLE t_ignore, t_ignore_alias, t_ignore_metadata, t_skip, t_skip_mid, t_unresolved;
    DROP TABLE t_delta, t_iceberg, t_paimon, t_sftp, t_globs, t_archive, t_plain;
"
