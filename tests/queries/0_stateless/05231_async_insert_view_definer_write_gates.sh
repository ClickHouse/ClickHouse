#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: uses Iceberg and S3 tables.
# Tag no-replicated-database: one of the views writes into a database that exists on one server only.

# Regression test for https://github.com/ClickHouse/ClickHouse/issues/120717
# A view is written with the settings and the rights of its definer, so they decide whether an asynchronous insert
# is refused before it is queued. The other cases are tested in 05231_async_insert_datalake_write_gates.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_async_definer_gates"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"
mkdir -p "${ROOT}"
echo '{"id":1}' > "${ROOT}/unresolved.jsonl"

# The adaptive timeout could make each of the inserts that wait take seconds.
ASYNC_WAIT=(--async_insert=1 --wait_for_async_insert=1
            --async_insert_use_adaptive_busy_timeout=0 --async_insert_busy_timeout_max_ms=10)
# The timeout is long enough for a wrongly accepted insert to be still in the queue when the queue is checked.
ASYNC_NOWAIT=(--async_insert=1 --wait_for_async_insert=0
              --async_insert_use_adaptive_busy_timeout=0 --async_insert_busy_timeout_max_ms=300000)
QUEUED="SELECT 'must not be queued', query FROM system.asynchronous_inserts WHERE position(query, currentDatabase()) > 0"

DEFINER_USER="definer_${CLICKHOUSE_DATABASE}"
DEFINER_USER_2="definer_2_${CLICKHOUSE_DATABASE}"
GONE_USER="gone_${CLICKHOUSE_DATABASE}"
UNRESOLVED_USER="unresolved_${CLICKHOUSE_DATABASE}"
RESTRICTED_USER="restricted_${CLICKHOUSE_DATABASE}"
COLUMN_USER="column_${CLICKHOUSE_DATABASE}"
URL_DATABASE="url_${CLICKHOUSE_DATABASE}"

echo '-- accepted, the definer may write'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" -q "
    CREATE USER ${DEFINER_USER} IDENTIFIED WITH no_password SETTINGS allow_insert_into_iceberg = 1;
    CREATE USER ${GONE_USER} IDENTIFIED WITH no_password SETTINGS ignore_materialized_views_with_dropped_target_table = 1;
    CREATE USER ${DEFINER_USER_2}, ${UNRESOLVED_USER}, ${RESTRICTED_USER}, ${COLUMN_USER} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${DEFINER_USER}, ${DEFINER_USER_2}, ${GONE_USER}, ${UNRESOLVED_USER};

    CREATE TABLE t_iceberg (id Int32) ENGINE = IcebergLocal('${ROOT}/iceberg/');
    CREATE TABLE t_src (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_iceberg_definer TO t_iceberg
        DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_src;
    INSERT INTO mv_iceberg_definer VALUES (2);
    SELECT 'iceberg, through a view', count() FROM t_iceberg;
    INSERT INTO t_src VALUES (3);
    SELECT 'iceberg, through a view on the source', count() FROM t_iceberg;

    -- An Alias starts an insert of its own, so the setting of the definer decides behind it.
    CREATE TABLE t_gone_src (id Int32) ENGINE = Null;
    CREATE TABLE t_gone (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_gone TO t_gone AS SELECT id FROM t_gone_src;
    DROP TABLE t_gone;
    CREATE TABLE a_gone_src ENGINE = Alias('t_gone_src');
    CREATE TABLE t_gone_outer (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_gone_alias TO a_gone_src
        DEFINER = ${GONE_USER} SQL SECURITY DEFINER AS SELECT id FROM t_gone_outer;
    INSERT INTO t_gone_outer VALUES (1);
"

# The definer resolves the target of its view, and this one may not read files. Every scan of system.tables resolves it too,
# with all rights: the file must stay readable, or the scans of other tests fail.
echo '-- accepted, the error of a definer that cannot resolve the target is ignored'
${CLICKHOUSE_CLIENT} "${ASYNC_WAIT[@]}" --send_logs_level=fatal --materialized_views_ignore_errors=1 -q "
    CREATE DATABASE ${URL_DATABASE} ENGINE = URL('file://');
    GRANT SELECT, INSERT ON ${URL_DATABASE}.* TO ${UNRESOLVED_USER};
    CREATE TABLE t_unresolved (id Int32) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_unresolved TO ${URL_DATABASE}.\`${ROOT}/unresolved.jsonl\`
        DEFINER = ${UNRESOLVED_USER} SQL SECURITY DEFINER AS SELECT id FROM t_unresolved;
    INSERT INTO t_unresolved SETTINGS async_insert = 0 VALUES (1);
    INSERT INTO t_unresolved VALUES (1);
    SELECT count() FROM t_unresolved;
    DROP VIEW mv_unresolved SYNC;
    DROP DATABASE ${URL_DATABASE};
"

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

    DROP VIEW mv_fork SYNC;
    DROP VIEW mv_fork_2 SYNC;
    CREATE MATERIALIZED VIEW mv_fork TO t_hop DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
    CREATE MATERIALIZED VIEW mv_fork_2 TO t_hop DEFINER = ${DEFINER_USER_2} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
"

# Without the Alias there is one insert, which writes mv_hop with the context of one of the two views only. Which one is
# not defined, but it is the same in both insert modes: when its definer may not write, both inserts are refused, and
# when the other one may not, both write two rows. Each insert has its own value, so the modes can be compared.
echo '-- both insert modes agree when one of two definers without an alias may not write'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --send_logs_level=fatal --ignore-error -q "
    ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = 0;
    INSERT INTO t_fork SETTINGS async_insert = 0 VALUES (5);
    INSERT INTO t_fork VALUES (6);
    SYSTEM FLUSH ASYNC INSERT QUEUE t_fork;
    ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = 1;
    ALTER USER ${DEFINER_USER_2} SETTINGS allow_insert_into_iceberg = 0;
    INSERT INTO t_fork SETTINGS async_insert = 0 VALUES (7);
    INSERT INTO t_fork VALUES (8);
    SYSTEM FLUSH ASYNC INSERT QUEUE t_fork;
" 2>&1 | grep -c 'SUPPORT_IS_DISABLED'

# A view and an Alias report the refusal of their target only to a user who may insert into the target.
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "
    SELECT 'iceberg, two views without an alias', countIf(id = 5) = countIf(id = 6), countIf(id = 7) = countIf(id = 8), countIf(id >= 5)
    FROM t_iceberg;

    SELECT '-- the access check comes before the refusal';
    CREATE TABLE t_archive (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}.zip :: data.parquet', 'clickhouse', 'clickhouse', Parquet);
    CREATE TABLE a_archive ENGINE = Alias('t_archive');
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.a_archive TO ${RESTRICTED_USER};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_src TO ${RESTRICTED_USER}, ${COLUMN_USER};
    GRANT INSERT(k) ON ${CLICKHOUSE_DATABASE}.t_archive TO ${COLUMN_USER};
    CREATE MATERIALIZED VIEW mv_archive_no_insert TO t_archive
        DEFINER = ${RESTRICTED_USER} SQL SECURITY DEFINER AS SELECT toUInt64(id) AS k FROM t_src;
    CREATE MATERIALIZED VIEW mv_archive_column TO t_archive
        DEFINER = ${COLUMN_USER} SQL SECURITY DEFINER AS SELECT toUInt64(id) AS k FROM t_src;

    INSERT INTO mv_archive_no_insert SETTINGS async_insert = 0 VALUES (1); -- { serverError ACCESS_DENIED }
    INSERT INTO mv_archive_no_insert VALUES (1); -- { serverError ACCESS_DENIED }
    -- Grants on all insertable columns are enough.
    INSERT INTO mv_archive_column VALUES (1); -- { serverError NOT_IMPLEMENTED }
"
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --user "${RESTRICTED_USER}" -q "
    INSERT INTO a_archive SETTINGS async_insert = 0 VALUES (1); -- { serverError ACCESS_DENIED }
    INSERT INTO a_archive VALUES (1); -- { serverError ACCESS_DENIED }
"

# SYNC: a definer stays in use, and cannot be dropped, until its view is actually removed.
${CLICKHOUSE_CLIENT} -q "
    ${QUEUED};
    DROP VIEW mv_archive_no_insert SYNC; DROP VIEW mv_archive_column SYNC; DROP VIEW mv_iceberg_definer SYNC;
    DROP VIEW mv_gone_alias SYNC; DROP VIEW mv_fork SYNC; DROP VIEW mv_fork_2 SYNC;
    DROP USER ${DEFINER_USER}, ${DEFINER_USER_2}, ${GONE_USER}, ${UNRESOLVED_USER}, ${RESTRICTED_USER}, ${COLUMN_USER};
    DROP TABLE mv_gone, mv_hop, a_gone_src, a_hop, a_archive;
    DROP TABLE t_src, t_gone_src, t_gone_outer, t_unresolved, t_fork, t_hop, t_iceberg, t_archive;
"
