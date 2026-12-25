#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-replicated-database
# Tag no-fasttest: delta-kernel, Iceberg, Paimon and SFTP pull in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.
# Tag no-replicated-database: kept for PaimonLocal, which no other test exercises without it.

# Regression test for https://github.com/ClickHouse/ClickHouse/issues/120717
# A write refused by a data lake write gate used to be acknowledged and then silently dropped
# when the insert was asynchronous and did not wait: the gates lived only on the sink path,
# which an asynchronous insert reaches in a background flush, long after the client was told
# the insert succeeded. The rows were lost with nothing but a `FlushError` row in
# `system.asynchronous_insert_log` to show it.
#
# `system.asynchronous_insert_log` is therefore the oracle for the queueing itself: while the
# defect was present the refused batch left a `FlushError` row there, and now that the insert
# is refused before it is queued there is no row at all.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_async_gates"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"
mkdir -p "${ROOT}"
cp -r "${CUR_DIR}/data_minio/paimon_no_partition" "${ROOT}/paimon"

# Both flags are load-bearing, as in 03148_async_queries_in_query_log_errors: with the adaptive
# timeout on, the batch can be scheduled immediately, and with it off the deadline thread drains
# it once the busy timeout expires (5000 ms under tests/config/users.d/timeouts.xml). Pushing the
# timeout out keeps the batch queued until this test flushes it, so the pre-fix flush error is
# recorded deterministically rather than racing the assertion.
ASYNC_NOWAIT=(--async_insert=1 --wait_for_async_insert=0
              --async_insert_use_adaptive_busy_timeout=0 --async_insert_busy_timeout_max_ms=300000)

# Rows the insert left in the queue, seen through the log the flush writes. `SYSTEM FLUSH ASYNC
# INSERT QUEUE` waits for the jobs it schedules itself, so one `SYSTEM FLUSH LOGS` after it is
# enough to read the outcome.
queued_rows() {
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE ${1}"
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS asynchronous_insert_log"
    ${CLICKHOUSE_CLIENT} -q "
        SELECT count() FROM system.asynchronous_insert_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
          AND database = currentDatabase() AND query_id = '${2}'"
}

# The same question for a table function, asked of the live queue instead. A batch queued by an
# `INSERT INTO FUNCTION` cannot be reached by `SYSTEM FLUSH ASYNC INSERT QUEUE <table>`: the queue
# keys its entries on the insert's `table_id` (`InsertQuery::getStorageID`), which is empty for a
# table function, so no table name matches it, and an unscoped flush would drain other tests'
# batches. The busy timeout above keeps the batch parked, so reading the queue needs no flush.
queued_now() {
    ${CLICKHOUSE_CLIENT} -q \
        "SELECT count() FROM system.asynchronous_inserts WHERE has(\`entries.query_id\`, '${1}')"
}

${CLICKHOUSE_CLIENT} -q "
    SET allow_delta_lake_writes = 1, allow_delta_lake_create_table = 1;
    CREATE TABLE t_delta (id Int32) ENGINE = DeltaLakeLocal('${ROOT}/delta', Parquet);
"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_iceberg (id Int32) ENGINE = IcebergLocal('${ROOT}/iceberg/')"
${CLICKHOUSE_CLIENT} --allow_experimental_paimon_storage_engine=1 -q \
    "CREATE TABLE t_paimon ENGINE = PaimonLocal('${ROOT}/paimon')"

echo '-- delta, writes off, asynchronous insert that does not wait: refused, not acknowledged'
QID="${CLICKHOUSE_DATABASE}_delta_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO t_delta VALUES (1)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows t_delta "${QID}")"
echo "-- rows in the table: $(${CLICKHOUSE_CLIENT} -q 'SELECT count() FROM t_delta')"

echo '-- delta control, writes on: an asynchronous insert still goes through'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=1 --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO t_delta VALUES (2)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_delta"

echo '-- delta control, writes off, synchronous insert: unchanged'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 -q "INSERT INTO t_delta VALUES (3)" 2>&1 \
    | grep -o -m1 'SUPPORT_IS_DISABLED'

# An `INSERT INTO FUNCTION` resolves to the same storage a named table does, and the gate is not an
# access check, so the table function's own access check does not stand in for it.
echo '-- delta through a table function, writes off, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_delta_tf_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO FUNCTION deltaLakeLocal('${ROOT}/delta') VALUES (4)" 2>&1 \
    | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- entries it left in the queue: $(queued_now "${QID}")"

# A materialized view has no sink of its own: it passes the write to its target table, so the target
# is the storage whose refusal has to be reported. The view is a named table, so the flush reaches it.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_src (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_delta TO t_delta AS SELECT id FROM t_src;
"

echo '-- delta through a materialized view, writes off, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_delta_mv_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO mv_delta VALUES (6)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows mv_delta "${QID}")"

echo '-- delta through a materialized view, writes on: an asynchronous insert still goes through'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=1 --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO mv_delta VALUES (7)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_delta"

# The flush also writes the views that depend on the table, and the views that depend on their targets.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_chain (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_chain TO t_src AS SELECT id FROM t_chain;
    CREATE TABLE a_src ENGINE = Alias('t_src');
"

echo '-- delta through a view on the source, writes off, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_delta_src_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO t_src VALUES (8)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows t_src "${QID}")"

echo '-- delta two views below the source, writes off, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_delta_chain_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO t_chain VALUES (8)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows t_chain "${QID}")"

echo '-- delta two views below the source, writes on: an asynchronous insert still goes through'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=1 --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO t_chain VALUES (9)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_delta"

echo '-- delta through a view on the target of a view inserted into, writes off, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_delta_mv_chain_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO mv_chain VALUES (8)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows mv_chain "${QID}")"

# An alias writes into its target with an insert of its own, which writes the target's views.
echo '-- delta through a view on the target of an alias, writes off, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_delta_alias_src_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO a_src VALUES (8)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows a_src "${QID}")"

# `materialized_views_ignore_errors` does not cover a target that refuses the write, in either insert mode.
echo '-- delta through a view on the source, writes off, errors of views ignored, both insert modes: refused'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 --materialized_views_ignore_errors=1 --async_insert=0 \
    -q "INSERT INTO t_src VALUES (8)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
QID="${CLICKHOUSE_DATABASE}_delta_src_ignore_nowait"
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 --materialized_views_ignore_errors=1 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO t_src VALUES (8)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows t_src "${QID}")"

# It covers a view that cannot be resolved, and what fails behind an `Alias` while the data is written.
# An insert that skips a view logs a warning, which is not an output of the query.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_ignore_src (id Int32) ENGINE = Memory;
    CREATE TABLE t_ignore_gone (id Int32) ENGINE = Null;
    CREATE TABLE a_delta ENGINE = Alias('t_delta');
    CREATE MATERIALIZED VIEW mv_ignore_gone TO t_ignore_gone AS SELECT id FROM t_ignore_src;
    CREATE MATERIALIZED VIEW mv_ignore_alias TO a_delta AS SELECT id FROM t_ignore_src;
    CREATE TABLE t_ignore_direct (id Int32) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_ignore_direct TO t_delta AS SELECT id FROM t_ignore_direct;
    DROP TABLE t_ignore_gone;
"
echo '-- errors of views ignored, a view with a dropped target and one refused behind an alias: accepted and flushed'
out=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal --allow_delta_lake_writes=0 --materialized_views_ignore_errors=1 --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO t_ignore_src VALUES (1)" 2>&1); rc=$?
echo "-- accepted and flushed: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_ignore_src"

# The file is broken after the view exists: a view is only created on a readable target.
URL_DATABASE="url_${CLICKHOUSE_DATABASE}"
UNREADABLE="${ROOT}/unreadable.parquet"
${CLICKHOUSE_LOCAL} -q "SELECT 1::Int32 AS id FORMAT Parquet" > "${UNREADABLE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${URL_DATABASE} ENGINE = URL('file://');
    CREATE MATERIALIZED VIEW mv_ignore_unreadable TO ${URL_DATABASE}.\`${UNREADABLE}\` AS SELECT id FROM t_ignore_direct;
"
echo 'not a Parquet file' > "${UNREADABLE}"

# The metadata is loaded before the target is asked, and a failure of that is ignored.
echo '-- errors of views ignored, writes off, one target cannot be read, the metadata of another cannot be loaded: accepted and flushed'
out=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal --allow_delta_lake_writes=0 --delta_lake_snapshot_version=1000 --materialized_views_ignore_errors=1 \
    --async_insert=1 --wait_for_async_insert=1 -q "INSERT INTO t_ignore_direct VALUES (1)" 2>&1); rc=$?
echo "-- accepted and flushed: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_ignore_direct"
echo '-- the same with errors of views not ignored: refused'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=1 "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_ignore_direct VALUES (2)" 2>&1 \
    | grep -o -m1 'CANNOT_EXTRACT_TABLE_STRUCTURE'

# A view that is skipped hides the views behind its target, whatever they would do.
${CLICKHOUSE_CLIENT} --allow_delta_lake_create_table=1 -q "
    CREATE TABLE t_skip_src (id Int32) ENGINE = Memory;
    CREATE TABLE t_skip_mid (id Int32) ENGINE = DeltaLakeLocal('${ROOT}/skip', Parquet);
    CREATE MATERIALIZED VIEW mv_skip TO t_skip_mid AS SELECT id FROM t_skip_src;
"
for target in t_iceberg t_skip_src; do
    echo "-- errors of views ignored, a view into ${target} behind a view that is skipped, both insert modes: accepted"
    ${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv_skip_behind TO ${target} AS SELECT id FROM t_skip_mid"
    for mode in 0 1; do
        out=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal --allow_delta_lake_writes=1 --delta_lake_snapshot_version=1000 --allow_insert_into_iceberg=0 \
            --materialized_views_ignore_errors=1 --async_insert=${mode} --wait_for_async_insert=1 -q "INSERT INTO t_skip_src VALUES (1)" 2>&1); rc=$?
        echo "-- accepted: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"
    done
    ${CLICKHOUSE_CLIENT} -q "DROP VIEW mv_skip_behind"
done
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_skip_src"

# The definer resolves the target of its view, and this one may not read files.
UNRESOLVED_USER="unresolved_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE USER ${UNRESOLVED_USER} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${UNRESOLVED_USER};
    GRANT SELECT, INSERT ON ${URL_DATABASE}.* TO ${UNRESOLVED_USER};
    CREATE TABLE t_unresolved_src (id Int32) ENGINE = Memory;
"
${CLICKHOUSE_LOCAL} -q "SELECT 1::Int32 AS id FORMAT Parquet" > "${ROOT}/unresolved.parquet"
${CLICKHOUSE_CLIENT} -q "
    CREATE MATERIALIZED VIEW mv_unresolved TO ${URL_DATABASE}.\`${ROOT}/unresolved.parquet\`
        DEFINER = ${UNRESOLVED_USER} SQL SECURITY DEFINER AS SELECT id FROM t_unresolved_src;
"
echo '-- errors of views ignored, a definer that cannot resolve the target of its view, both insert modes: accepted'
for mode in 0 1; do
    out=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal --materialized_views_ignore_errors=1 --async_insert=${mode} --wait_for_async_insert=1 \
        -q "INSERT INTO t_unresolved_src VALUES (1)" 2>&1); rc=$?
    echo "-- accepted: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"
done
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_unresolved_src"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_gone_src (id Int32) ENGINE = Null;
    CREATE TABLE t_gone (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_gone TO t_gone AS SELECT id FROM t_gone_src;
    DROP TABLE t_gone;
"
echo '-- a view whose target is dropped, asynchronous insert that does not wait: refused, as the flush would'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_gone_src VALUES (1)" 2>&1 | grep -o -m1 'UNKNOWN_TABLE'

echo '-- the same with ignore_materialized_views_with_dropped_target_table: still accepted on the initiator'
out=$(${CLICKHOUSE_CLIENT} --ignore_materialized_views_with_dropped_target_table=1 "${ASYNC_NOWAIT[@]}" \
    -q "INSERT INTO t_gone_src VALUES (1)" 2>&1); rc=$?
echo "-- accepted on the initiator: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_gone_src"

# An `Alias` starts an insert of its own, so behind a definer view the setting of the definer decides.
GONE_USER="gone_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE USER ${GONE_USER} IDENTIFIED WITH no_password SETTINGS ignore_materialized_views_with_dropped_target_table = 1;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${GONE_USER};
    CREATE TABLE a_gone_src ENGINE = Alias('t_gone_src');
    CREATE TABLE t_gone_outer (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_gone_alias TO a_gone_src
        DEFINER = ${GONE_USER} SQL SECURITY DEFINER AS SELECT id FROM t_gone_outer;
"
echo '-- the same with the setting on the definer of a view writing through an alias: accepted and flushed'
out=$(${CLICKHOUSE_CLIENT} --async_insert=1 --wait_for_async_insert=1 -q "INSERT INTO t_gone_outer VALUES (1)" 2>&1); rc=$?
echo "-- accepted and flushed: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"

echo '-- iceberg, inserts off, asynchronous insert that does not wait: refused, not acknowledged'
QID="${CLICKHOUSE_DATABASE}_iceberg_nowait"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=0 "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO t_iceberg VALUES (1)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
echo "-- rows queued by it: $(queued_rows t_iceberg "${QID}")"

echo '-- iceberg control, inserts on: an asynchronous insert still goes through'
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO t_iceberg VALUES (2)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_iceberg"

# A `DEFINER` view runs its write under the definer's settings, not the invoker's, so the target has to be
# asked the same way, or a write the sink would accept is refused first. No test profile sets Iceberg's gate.
DEFINER_USER="definer_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE USER ${DEFINER_USER} IDENTIFIED WITH no_password SETTINGS allow_insert_into_iceberg = 1;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${DEFINER_USER};
    CREATE MATERIALIZED VIEW mv_iceberg_definer TO t_iceberg
        DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_src;
"

echo '-- iceberg through a definer view: the definer may write, the invoker session may not: accepted'
${CLICKHOUSE_CLIENT} --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO mv_iceberg_definer VALUES (8)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_iceberg"

echo '-- iceberg through a definer view on the source: the definer may write, the invoker session may not: accepted'
${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=1 --async_insert=1 --wait_for_async_insert=1 \
    -q "INSERT INTO t_src VALUES (10)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_iceberg"

# Each view that writes into an `Alias` starts an insert of its own behind it, so one table is written with two contexts.
# The order of the views is not defined, so each definer is the refused one once.
DEFINER_USER_2="definer_2_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    CREATE USER ${DEFINER_USER_2} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${DEFINER_USER_2};
    CREATE TABLE t_fork (id Int32) ENGINE = Null;
    CREATE TABLE t_hop (id Int32) ENGINE = Null;
    CREATE TABLE a_hop ENGINE = Alias('t_hop');
    CREATE MATERIALIZED VIEW mv_hop TO t_iceberg AS SELECT id FROM t_hop;
    CREATE MATERIALIZED VIEW mv_fork TO a_hop DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
    CREATE MATERIALIZED VIEW mv_fork_2 TO a_hop DEFINER = ${DEFINER_USER_2} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
"
echo '-- iceberg behind an alias that two definer views share, one definer may not write: refused, whichever it is'
for allowed in "1 0" "0 1"; do
    read -r first second <<< "${allowed}"
    ${CLICKHOUSE_CLIENT} -q "
        ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = ${first};
        ALTER USER ${DEFINER_USER_2} SETTINGS allow_insert_into_iceberg = ${second};
    "
    QID="${CLICKHOUSE_DATABASE}_iceberg_fork_nowait_${first}"
    ${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
        -q "INSERT INTO t_fork VALUES (11)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED'
    echo "-- rows queued by it: $(queued_rows t_fork "${QID}")"
done

echo '-- the same when both definers may write: accepted'
${CLICKHOUSE_CLIENT} -q "
    ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = 1;
    ALTER USER ${DEFINER_USER_2} SETTINGS allow_insert_into_iceberg = 1;
"
${CLICKHOUSE_CLIENT} --async_insert=1 --wait_for_async_insert=1 --parallel_view_processing=0 -q "INSERT INTO t_fork VALUES (12)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t_iceberg"

# Without the `Alias` there is one insert, which writes `mv_hop` with the context of one of the two views only.
# Which one is not defined, but it is the same in both insert modes.
${CLICKHOUSE_CLIENT} -q "
    DROP VIEW mv_fork SYNC; DROP VIEW mv_fork_2 SYNC;
    CREATE MATERIALIZED VIEW mv_fork TO t_hop DEFINER = ${DEFINER_USER} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
    CREATE MATERIALIZED VIEW mv_fork_2 TO t_hop DEFINER = ${DEFINER_USER_2} SQL SECURITY DEFINER AS SELECT id FROM t_fork;
"
echo '-- iceberg behind a table that the two views share, one definer may not write: both insert modes agree'
for allowed in "1 0" "0 1"; do
    read -r first second <<< "${allowed}"
    ${CLICKHOUSE_CLIENT} -q "
        ALTER USER ${DEFINER_USER} SETTINGS allow_insert_into_iceberg = ${first};
        ALTER USER ${DEFINER_USER_2} SETTINGS allow_insert_into_iceberg = ${second};
    "
    sync=$(${CLICKHOUSE_CLIENT} --async_insert=0 -q "INSERT INTO t_fork VALUES (13)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED')
    async=$(${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_fork VALUES (13)" 2>&1 | grep -o -m1 'SUPPORT_IS_DISABLED')
    [ "${sync}" == "${async}" ] && echo "agree" || echo "synchronous: '${sync}', asynchronous: '${async}'"
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_fork"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_loop (id Int32) ENGINE = Null;
    CREATE TABLE a_loop ENGINE = Alias('t_loop');
    CREATE MATERIALIZED VIEW mv_loop TO a_loop AS SELECT id FROM t_loop;
    CREATE TABLE t_ring (id Int32) ENGINE = Null;
    CREATE TABLE t_ring_2 (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW mv_ring TO t_ring_2 AS SELECT id FROM t_ring;
    CREATE MATERIALIZED VIEW mv_ring_2 TO t_ring AS SELECT id FROM t_ring_2;
"
# Not tried synchronously: that insert fails only when it runs out of stack, which can take minutes.
echo '-- a view that writes into its own source through an alias, asynchronous insert that does not wait: refused'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_loop VALUES (1)" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
echo '-- two views that write into the source of each other, both insert modes, also with errors of views ignored: refused'
for mode in "--async_insert=0" "${ASYNC_NOWAIT[*]}"; do
    for ignore in 0 1; do
        # shellcheck disable=SC2086
        ${CLICKHOUSE_CLIENT} ${mode} --materialized_views_ignore_errors=${ignore} -q "INSERT INTO t_ring VALUES (1)" 2>&1 | grep -o -m1 'TOO_DEEP_RECURSION'
    done
done

# A refreshable view reads its source on its own schedule, so an insert into the source does not write it.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_refresh_src (id Int32) ENGINE = Null;
    CREATE MATERIALIZED VIEW rmv_delta REFRESH EVERY 1 YEAR APPEND TO t_delta EMPTY AS SELECT id FROM t_refresh_src;
"
echo '-- delta through a refreshable view on the source, writes off: still accepted on the initiator'
out=$(${CLICKHOUSE_CLIENT} --allow_delta_lake_writes=0 "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_refresh_src VALUES (1)" 2>&1); rc=$?
echo "-- accepted on the initiator: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_refresh_src"

# Paimon has no writer at all, so its refusal comes from the unsupported default rather than from
# a setting; the initiator must report it for the same reason.
echo '-- paimon, asynchronous insert that does not wait: refused, not acknowledged'
QID="${CLICKHOUSE_DATABASE}_paimon_nowait"
${CLICKHOUSE_CLIENT} --allow_experimental_paimon_storage_engine=1 "${ASYNC_NOWAIT[@]}" \
    --query_id="${QID}" -q "INSERT INTO t_paimon VALUES (1)" 2>&1 \
    | grep -o -m1 'Writes are not supported for engine'
echo "-- rows queued by it: $(queued_rows t_paimon "${QID}")"

echo '-- paimon, synchronous insert: unchanged'
${CLICKHOUSE_CLIENT} --allow_experimental_paimon_storage_engine=1 \
    -q "INSERT INTO t_paimon VALUES (1)" 2>&1 \
    | grep -o -m1 'Writes are not supported for engine'

# The SFTP engine has no writer either, and it is not a data lake. Its refusal needs no SFTP server.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_sftp (k UInt64) ENGINE = SFTP('sftp://user@127.0.0.1:1/file.csv', 'CSV')"
echo '-- sftp, asynchronous insert that does not wait: refused, not acknowledged'
QID="${CLICKHOUSE_DATABASE}_sftp_nowait"
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --query_id="${QID}" -q "INSERT INTO t_sftp VALUES (1)" 2>&1 \
    | grep -o -m1 'Writes are not supported for engine'
echo "-- rows queued by it: $(queued_rows t_sftp "${QID}")"

# Plain object storage is refused for a path it cannot write to at all, which is decided from the
# path alone, before anything is written.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE t_globs (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_*.parquet', 'clickhouse', 'clickhouse', Parquet);
    CREATE TABLE t_archive (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}.zip :: data.parquet', 'clickhouse', 'clickhouse', Parquet);
    CREATE TABLE t_plain (k UInt64) ENGINE = S3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_plain.parquet', 'clickhouse', 'clickhouse', Parquet);
"

echo '-- plain object storage, globbed path, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_globs_nowait"
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --query_id="${QID}" \
    -q "INSERT INTO t_globs VALUES (1)" 2>&1 | grep -o -m1 'Table is in readonly mode'
echo "-- rows queued by it: $(queued_rows t_globs "${QID}")"

echo '-- plain object storage, archive path, asynchronous insert that does not wait'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_archive VALUES (1)" 2>&1 \
    | grep -o -m1 'Write into archive is not supported'

echo '-- plain object storage through a table function, globbed path, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_globs_tf_nowait"
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --query_id="${QID}" -q \
    "INSERT INTO FUNCTION s3('http://localhost:11111/test/${CLICKHOUSE_DATABASE}_tf_*.parquet', 'clickhouse', 'clickhouse', Parquet, 'k UInt64') VALUES (1)" 2>&1 \
    | grep -o -m1 'Table is in readonly mode'
echo "-- entries it left in the queue: $(queued_now "${QID}")"

# The cluster storage is a carrier of its own, and only an explicit cluster function builds it on the
# initiator for an insert: the plain table function builds it only for a read.
echo '-- plain object storage through a cluster table function, globbed path, asynchronous insert that does not wait'
QID="${CLICKHOUSE_DATABASE}_globs_cluster_nowait"
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" --query_id="${QID}" -q \
    "INSERT INTO FUNCTION s3Cluster('test_shard_localhost', 'http://localhost:11111/test/${CLICKHOUSE_DATABASE}_cl_*.parquet', 'clickhouse', 'clickhouse', Parquet, 'k UInt64') VALUES (1)" 2>&1 \
    | grep -o -m1 'Table is in readonly mode'
echo "-- entries it left in the queue: $(queued_now "${QID}")"

# The initiator must not start refusing a writable plain object storage table. Asserted positively,
# on the client's own status and output, so that an unrelated failure cannot satisfy it; the batch is
# never flushed here, so nothing is written for this case either.
echo '-- plain object storage, ordinary path: still accepted on the initiator'
out=$(${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO t_plain VALUES (1)" 2>&1); rc=$?
echo "-- accepted on the initiator: rc=${rc} output_lines=$(printf '%s' "${out}" | grep -c . || true)"

# That accepted batch stays queued until the busy timeout expires, which outlives this test. Drain
# it, scoped to its own table, so that a later unscoped flush cannot write to a dropped table. Its
# outcome depends on the endpoint and is not this test's subject.
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE t_plain" 2>/dev/null || true

# A delegating table may report its target's refusal only to a user its `write` would let write to the
# target: the refusal names the target's path. Both carriers here check `INSERT` on the target first.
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

echo '-- archive path through an alias, user without access to the target, synchronous and asynchronous insert'
for mode in "--async_insert=0" "${ASYNC_NOWAIT[*]}"; do
    # shellcheck disable=SC2086
    ${CLICKHOUSE_CLIENT} --user "${RESTRICTED_USER}" ${mode} -q "INSERT INTO a_archive VALUES (1)" 2>&1 \
        | grep -o -m1 -E 'ACCESS_DENIED|Write into archive is not supported'
done

echo '-- archive path through a definer view whose definer may not insert into the target, both insert modes'
for mode in "--async_insert=0" "${ASYNC_NOWAIT[*]}"; do
    # shellcheck disable=SC2086
    ${CLICKHOUSE_CLIENT} ${mode} -q "INSERT INTO mv_archive_no_insert VALUES (1)" 2>&1 \
        | grep -o -m1 -E 'ACCESS_DENIED|Write into archive is not supported'
done

# Column-level grants on every insertable column are enough to insert, so the target's refusal still reaches the initiator.
echo '-- archive path through a definer view whose definer may insert one column, asynchronous insert that does not wait'
${CLICKHOUSE_CLIENT} "${ASYNC_NOWAIT[@]}" -q "INSERT INTO mv_archive_column VALUES (1)" 2>&1 \
    | grep -o -m1 -E 'ACCESS_DENIED|Write into archive is not supported'

# `SYNC`: a definer stays in use, and cannot be dropped, until its view is actually removed.
${CLICKHOUSE_CLIENT} -q "
    DROP VIEW mv_archive_no_insert SYNC; DROP VIEW mv_archive_column SYNC; DROP TABLE a_archive;
    DROP VIEW mv_ignore_alias; DROP VIEW mv_ignore_gone; DROP VIEW mv_ignore_direct;
    DROP VIEW mv_unresolved SYNC; DROP TABLE t_unresolved_src; DROP USER ${UNRESOLVED_USER};
    DROP VIEW mv_skip; DROP TABLE t_skip_src; DROP TABLE t_skip_mid;
    DROP VIEW mv_ignore_unreadable; DROP DATABASE ${URL_DATABASE};
    DROP TABLE a_delta; DROP TABLE t_ignore_src; DROP TABLE t_ignore_direct;
    DROP VIEW mv_gone_alias SYNC; DROP TABLE a_gone_src; DROP TABLE t_gone_outer;
    DROP VIEW mv_fork SYNC; DROP VIEW mv_fork_2 SYNC; DROP VIEW mv_hop; DROP TABLE a_hop; DROP TABLE t_hop; DROP TABLE t_fork;
    DROP VIEW mv_loop; DROP TABLE a_loop; DROP TABLE t_loop;
    DROP VIEW mv_ring; DROP VIEW mv_ring_2; DROP TABLE t_ring; DROP TABLE t_ring_2;
    DROP VIEW mv_iceberg_definer SYNC; DROP VIEW mv_delta; DROP VIEW mv_chain; DROP VIEW rmv_delta; DROP VIEW mv_gone;
    DROP TABLE a_src; DROP TABLE t_chain; DROP TABLE t_refresh_src; DROP TABLE t_gone_src; DROP TABLE t_src;
    DROP TABLE t_delta; DROP TABLE t_iceberg; DROP TABLE t_paimon; DROP TABLE t_sftp;
    DROP TABLE t_globs; DROP TABLE t_archive; DROP TABLE t_plain;
    DROP USER ${DEFINER_USER}; DROP USER ${DEFINER_USER_2}; DROP USER ${RESTRICTED_USER}; DROP USER ${COLUMN_USER}; DROP USER ${GONE_USER};
"
